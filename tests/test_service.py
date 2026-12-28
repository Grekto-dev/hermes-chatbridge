"""Service: sending with click authorization, automatic reply, chat creation, notices."""
import os
import sqlite3
import unittest

from chatbridge import core, outbox, service
from chatbridge.core import BridgeError
from chatbridge.service import ALWAYS, BOTH, CREATE, DENY, NO_CREATE, ONCE

from helpers import LEAD, OTHER, LEGACY, OPS, Asker, Base, row


class SendAuthorizedTests(Base):
    def setUp(self):
        super().setUp()
        self.allow((LEAD, OPS))
        self.b = self.bridge()

    def test_delivers_and_explains_that_the_reply_comes_later(self):
        res = self.b.send(LEAD, "build agent", "Run the deploy.")
        self.assertEqual((res["ok"], res["sent"], res["status"], res["via"], res["hop"]), (True, True, "delivered", "gateway", 1))
        self.assertEqual(res["to"], {"id": OPS, "title": "Build agent"})
        self.assertIn("ON ITS OWN", res["summary"])
        self.assertIn("out of the gateway's memory", res["state_note"])
        text = self.gw.sent[0]["text"]
        self.assertIn('From: "Project coordinator"', text)
        self.assertIn("Run the deploy.", text)
        self.assertEqual(self.ledger(), [("queued", "Build agent"), ("delivered", "Build agent")])

    def test_no_card_is_shown_for_an_already_authorized_path(self):
        asker = Asker(DENY)
        self.assertTrue(self.b.send(LEAD, OPS, "hi", asker=asker)["sent"])
        self.assertEqual(asker.asked, [])

    def test_sender_identity_comes_from_hermes_not_from_the_agent(self):
        # The sender is the id Hermes hands to the handler; there is no argument for the agent to say who it is.
        import inspect
        self.assertNotIn("from_session", inspect.signature(self.b.send).parameters)
        self.b.send(LEAD, OPS, "hi")
        self.assertEqual(outbox.listing("sent")[0]["from"], LEAD)

    def test_queued_when_gateway_is_down_and_says_why(self):
        self.gw.fail = [BridgeError("gateway_unavailable", "down")]
        res = self.b.send(LEAD, OPS, "hi")
        self.assertEqual((res["ok"], res["sent"], res["status"], res["why"]), (True, False, "queued", "gateway_unavailable"))
        self.assertIn("NOT delivered YET", res["summary"])
        self.assertIn("gateway down", res["summary"])
        self.clock.sleep(5)
        self.b.router.pump()
        self.assertEqual(len(self.gw.sent), 1, "delivered on its own when the gateway is back")

    def test_permanent_failure_is_an_error_not_a_silent_queue(self):
        self.gw.fail = [BridgeError("resume_refused", "will not open")]
        with self.assertRaises(BridgeError) as cm:
            self.b.send(LEAD, OPS, "hi")
        self.assertEqual(cm.exception.code, "resume_refused")

    def test_validation_errors_are_logged_and_nothing_is_queued(self):
        for kwargs, code in ((dict(to=LEAD), "target_not_found"), (dict(message="  "), "empty_message"),
                             (dict(message="x" * 9000), "too_long"), (dict(to="zzz missing"), "target_not_found")):
            with self.assertRaises(BridgeError) as cm:
                self.b.send(LEAD, **{"to": OPS, "message": "hi", **kwargs})
            self.assertEqual(cm.exception.code, code, kwargs)
        self.assertEqual(outbox.queued(), [])
        self.assertEqual(len([s for s, _ in self.ledger() if s.startswith("refused:")]), 4)

    def test_new_chat_not_yet_in_inventory_can_still_send(self):
        self.allow(("local-justcreated", OPS))
        res = self.b.send("local-justcreated", OPS, "hi")
        self.assertTrue(res["sent"])

    def test_subagent_session_sends_as_its_parent_chat(self):
        db = sqlite3.connect(os.environ["CHATBRIDGE_STATE_DB"])
        db.execute("CREATE TABLE sessions (id TEXT, title TEXT, source TEXT, parent_session_id TEXT, started_at REAL, "
                   "ended_at REAL, message_count INTEGER)")
        db.execute("INSERT INTO sessions VALUES ('sub-1', 'Subagent', 'subagent', ?, 1, NULL, 3)", (LEAD,))
        db.commit(); db.close()
        self.b.send("sub-1", OPS, "hi")
        self.assertEqual(outbox.listing("sent")[0]["from"], LEAD)

    def test_already_authorized_target_wins_over_a_similar_title(self):
        self.gw.rows.append(row("local-older", "Old build agent"))
        self.assertEqual(self.b.send(LEAD, "build", "hi")["to"]["id"], OPS)

    def test_rate_limit_applies(self):
        for _ in range(6):
            self.b.send(LEAD, OPS, "hi")
        with self.assertRaises(BridgeError) as cm:
            self.b.send(LEAD, OPS, "hi")
        self.assertEqual(cm.exception.code, "rate_pair")


class AuthorizationTests(Base):
    def setUp(self):
        super().setUp()
        self.b = self.bridge()

    def test_first_message_asks_the_user_with_who_and_what(self):
        asker = Asker(ALWAYS)
        res = self.b.send(LEAD, "docs", "I need the posting calendar.", asker=asker)
        self.assertTrue(res["sent"])
        question = asker.asked[0][0]
        self.assertEqual(question["choices"], [ALWAYS, BOTH, ONCE, DENY])
        self.assertFalse(question["multi_select"])
        for part in ("Project coordinator", "Docs agent", "I need the posting calendar."):
            self.assertIn(part, question["question"])

    def test_always_allows_one_direction_only(self):
        self.b.send(LEAD, LEGACY, "hi", asker=Asker(ALWAYS))
        policy = core.load_policy()
        self.assertTrue(core.is_allowed(policy, LEAD, LEGACY))
        self.assertFalse(core.is_allowed(policy, LEGACY, LEAD))
        self.assertEqual(policy["links"][0]["by"], "click")
        again = Asker(DENY)
        self.assertTrue(self.b.send(LEAD, LEGACY, "again", asker=again)["sent"])
        self.assertEqual(again.asked, [], "the user decides only once per pair")

    def test_both_allows_the_way_back(self):
        self.b.send(LEAD, LEGACY, "hi", asker=Asker(BOTH))
        policy = core.load_policy()
        self.assertTrue(core.is_allowed(policy, LEAD, LEGACY) and core.is_allowed(policy, LEGACY, LEAD))

    def test_once_sends_this_message_and_keeps_the_path_closed(self):
        self.assertTrue(self.b.send(LEAD, LEGACY, "hi", asker=Asker(ONCE))["sent"])
        self.assertEqual(core.load_policy()["links"], [])
        second = Asker(ONCE)
        self.b.send(LEAD, LEGACY, "another", asker=second)
        self.assertEqual(len(second.asked), 1, "the next message asks again")

    def test_deny_sends_nothing_and_tells_the_agent_to_stop(self):
        with self.assertRaises(BridgeError) as cm:
            self.b.send(LEAD, LEGACY, "hi", asker=Asker(DENY))
        self.assertEqual(cm.exception.code, "denied")
        self.assertIn("DENIED", cm.exception.message)
        self.assertEqual((self.gw.sent, outbox.queued(), core.load_policy()["links"]), ([], [], []))
        self.assertEqual(outbox.listing("dead")[0]["state"], "denied")
        self.assertIn(("refused:denied", "Docs agent"), self.ledger())

    def test_no_answer_keeps_the_message_until_the_user_decides(self):
        for asker, reason in ((Asker(None, "timed_out"), "did not answer in time"),
                              (Asker(None, "undelivered"), "no one was viewing"), (None, "no way to show")):
            b = self.bridge()
            res = b.send(LEAD, OTHER if asker is None else LEGACY if asker.outcome == "timed_out" else OPS, "hi", asker=asker)
            self.assertEqual((res["ok"], res["sent"], res["status"]), (True, False, "awaiting_authorization"))
            self.assertIn("NOT been sent", res["summary"])
            self.assertIn(reason, res["summary"])
            self.assertIn("/bridge", res["summary"])
        self.assertEqual(self.gw.sent, [])
        self.assertEqual(len(outbox.queued("awaiting_auth")), 3)
        self.assertEqual(core.load_policy()["links"], [])

    def test_free_text_answer_is_not_an_authorization(self):
        res = self.b.send(LEAD, LEGACY, "hi", asker=Asker("you can send it, but only tomorrow"))
        self.assertEqual(res["status"], "awaiting_authorization")
        self.assertIn("you can send it, but only tomorrow", res["summary"])
        self.assertEqual(self.gw.sent, [])

    def test_card_that_crashes_counts_as_no_answer(self):
        def broken(_questions):
            raise RuntimeError("client crashed")
        self.assertEqual(self.b.send(LEAD, LEGACY, "hi", asker=broken)["status"], "awaiting_authorization")

    def test_unanswered_card_is_not_reopened_for_every_message(self):
        asker = Asker(None, "timed_out")
        self.b.send(LEAD, LEGACY, "one", asker=asker)
        res = self.b.send(LEAD, LEGACY, "two", asker=asker)
        self.assertEqual((len(asker.asked), res["status"]), (1, "awaiting_authorization"))
        self.clock.sleep(service.REASK_AFTER_S + 1)
        self.b.send(LEAD, LEGACY, "three", asker=asker)
        self.assertEqual(len(asker.asked), 2)

    def test_pending_messages_per_pair_are_capped(self):
        for n in range(service.MAX_AWAITING_PER_PAIR):
            self.b.send(LEAD, LEGACY, f"msg {n}", asker=None)
        with self.assertRaises(BridgeError) as cm:
            self.b.send(LEAD, LEGACY, "one more", asker=None)
        self.assertEqual(cm.exception.code, "awaiting_authorization")

    def test_invalid_message_never_reaches_the_user_card(self):
        asker = Asker(ALWAYS)
        with self.assertRaises(BridgeError):
            self.b.send(LEAD, LEGACY, "x" * 9000, asker=asker)
        self.assertEqual(asker.asked, [])

    def test_locked_mode_never_asks_and_hides_unreleased_chats(self):
        with core.edit_policy() as policy:
            policy["auth_mode"] = "locked"
        asker = Asker(ALWAYS)
        with self.assertRaises(BridgeError) as cm:
            self.b.send(LEAD, LEGACY, "hi", asker=asker)
        self.assertEqual((cm.exception.code, asker.asked, outbox.queued()), ("not_allowed", [], []))
        self.allow((LEAD, LEGACY))
        self.assertTrue(self.b.send(LEAD, LEGACY, "hi", asker=asker)["sent"])


class UserDecisionTests(Base):
    """The user decides later, through /bridge or the CLI."""

    def setUp(self):
        super().setUp()
        self.b = self.bridge()
        self.b.send(LEAD, LEGACY, "first", asker=None)
        self.b.send(LEAD, LEGACY, "second", asker=None)
        self.b.send(OPS, LEAD, "from ops", asker=None)

    def test_requests_are_grouped_by_pair_with_previews(self):
        reqs = self.b.requests()
        self.assertEqual([(r["from_title"], r["to_title"], len(r["messages"])) for r in reqs],
                         [("Project coordinator", "Docs agent", 2), ("Build agent", "Project coordinator", 1)])
        self.assertEqual(reqs[0]["messages"][0]["preview"], "first")

    def test_approve_releases_every_waiting_message_of_that_pair_only(self):
        res = self.b.decide(LEAD, LEGACY, ALWAYS, by="cli")
        self.assertEqual(len(res["released"]), 2)
        self.assertEqual([s["session_id"] for s in self.gw.sent], [LEGACY, LEGACY])
        self.assertEqual(len(outbox.queued("awaiting_auth")), 1, "the other pair's request is still waiting")
        self.assertEqual(core.load_policy()["links"][0]["by"], "cli")

    def test_once_releases_without_opening_the_path(self):
        self.b.decide(LEAD, LEGACY, ONCE)
        self.assertEqual((len(self.gw.sent), core.load_policy()["links"]), (2, []))

    def test_deny_discards_and_notifies_the_sender(self):
        res = self.b.decide(LEAD, LEGACY, DENY)
        self.assertEqual(len(res["denied"]), 2)
        notices = [m for m in outbox.listing("queue") + outbox.listing("sent") if m["kind"] == "notice"]
        self.assertEqual(len(notices), 2)
        self.assertEqual({n["to"] for n in notices}, {LEAD})
        self.assertIn("DENIED", notices[0]["text"])
        self.assertFalse(any("first" in s["text"] and "MESSAGE FROM ANOTHER CHAT" in s["text"] for s in self.gw.sent))

    def test_unknown_decision_is_refused(self):
        with self.assertRaises(BridgeError):
            self.b.decide(LEAD, LEGACY, "Maybe")


class ReplyTests(Base):
    def setUp(self):
        super().setUp()
        self.allow((LEAD, OPS))
        self.b = self.bridge()
        self.b.send(LEAD, OPS, "Which version is in production?")
        self.msg = outbox.listing("sent")[0]
        self.prompt = self.gw.sent[0]["text"]

    def replies(self):
        return [m for b in ("queue", "sent") for m in outbox.listing(b) if m["kind"] == "reply"]

    def test_final_answer_goes_back_to_the_sender_automatically(self):
        self.b.turn_started(OPS, self.prompt)
        ids = self.b.turn_replied(OPS, self.prompt, "Version 4.2.1, live since yesterday.")
        self.b.router.pump()
        reply = outbox.get(ids[0])
        self.assertEqual((reply["kind"], reply["from"], reply["to"], reply["in_reply_to"]), ("reply", OPS, LEAD, self.msg["id"]))
        back = self.gw.sent[1]
        self.assertEqual(back["session_id"], LEAD)
        self.assertIn("REPLY FROM ANOTHER CHAT", back["text"])
        self.assertIn("Version 4.2.1, live since yesterday.", back["text"])
        original = outbox.get(self.msg["id"])
        self.assertEqual((original["state"], original["reply_id"]), ("answered", ids[0]))

    def test_reply_needs_no_authorization_of_its_own(self):
        self.assertFalse(core.is_allowed(core.load_policy(), OPS, LEAD))
        self.b.turn_replied(OPS, self.prompt, "ok")
        self.b.router.pump()
        self.assertEqual(self.gw.sent[1]["session_id"], LEAD)

    def test_answered_only_once(self):
        self.assertEqual(len(self.b.turn_replied(OPS, self.prompt, "one")), 1)
        self.assertEqual(self.b.turn_replied(OPS, self.prompt, "two"), [])
        self.assertEqual(len(self.replies()), 1)

    def test_reply_is_terminal_no_ping_pong(self):
        self.b.turn_replied(OPS, self.prompt, "answer")
        self.b.router.pump()
        reply_prompt = self.gw.sent[1]["text"]
        self.b.turn_started(LEAD, reply_prompt)
        self.assertEqual(self.b.turn_replied(LEAD, reply_prompt, "thanks!"), [])
        self.b.router.pump()
        self.assertEqual(len(self.gw.sent), 2, "the lead's answer to the reply does not go back to ops")

    def test_no_reply_when_sender_did_not_want_one(self):
        self.b.send(LEAD, OPS, "just letting you know", want_reply=False)
        prompt = self.gw.sent[1]["text"]
        self.assertIn("does not expect a reply", prompt)
        self.assertEqual(self.b.turn_replied(OPS, prompt, "noted"), [])

    def test_session_that_only_quotes_the_envelope_does_not_answer(self):
        # E.g. a subagent of the ops chat that received the message text inside its delegated goal.
        self.assertIsNone(self.b.turn_started("sub-of-ops", self.prompt))
        self.assertEqual(self.b.turn_replied("sub-of-ops", self.prompt, "subagent answer"), [])
        self.assertEqual(self.b.turn_replied(OTHER, self.prompt, "another chat pasted the text"), [])
        self.assertEqual(self.replies(), [])

    def test_two_messages_merged_into_one_turn_are_both_answered(self):
        self.allow((LEGACY, OPS))
        self.b.send(LEGACY, OPS, "And the domain?")
        merged = self.prompt + "\n\n" + self.gw.sent[1]["text"] + "\n\ntext the user typed"
        self.b.turn_started(OPS, merged)
        self.assertEqual(len(self.b.turn_replied(OPS, merged, "A single answer to both.")), 2)
        self.assertEqual({r["to"] for r in self.replies()}, {LEAD, LEGACY})

    def test_empty_answer_still_closes_the_loop(self):
        self.b.turn_replied(OPS, self.prompt, "   ")
        self.assertIn("without writing anything", self.replies()[0]["text"])

    def test_long_answer_is_saved_to_a_file_and_the_path_is_sent(self):
        long = "reply line\n" * 1000
        self.b.turn_replied(OPS, self.prompt, long)
        text = self.replies()[0]["text"]
        self.assertLessEqual(len(text), 8000)
        path = core.state_dir() / "replies" / f"{self.msg['id']}.md"
        self.assertIn(str(path), text)
        self.assertEqual(path.read_text("utf-8"), long.strip())
        if os.name != "nt":
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_hop_grows_only_inside_a_turn_triggered_by_the_bridge(self):
        self.allow((OPS, LEGACY))
        self.b.turn_started(OPS, self.prompt)                    # ops turn triggered by the message (hop 1)
        self.assertEqual(self.b.send(OPS, LEGACY, "passing it on", session_id=OPS)["hop"], 2)
        self.b.turn_ended(OPS, completed=True)
        self.b.turn_started(OPS, "message typed by the user")
        self.assertEqual(self.b.send(OPS, LEGACY, "user request", session_id=OPS)["hop"], 1)

    def test_chain_without_the_user_stops_at_max_hops(self):
        self.allow((OPS, LEAD))
        prompt, sender, target = self.prompt, OPS, LEAD
        for hop in (2, 3, 4):
            self.b.turn_started(sender, prompt)
            self.assertEqual(self.b.send(sender, target, f"hop {hop}", session_id=sender)["hop"], hop)
            prompt = self.gw.sent[-1]["text"]
            sender, target = target, sender
        self.b.turn_started(sender, prompt)
        with self.assertRaises(BridgeError) as cm:
            self.b.send(sender, target, "hop 5", session_id=sender)
        self.assertEqual(cm.exception.code, "max_hops")
        self.assertIn("summarize the state for the user", cm.exception.message)

    def test_reply_keeps_the_hop_so_the_next_send_counts(self):
        self.b.turn_replied(OPS, self.prompt, "answer")
        self.b.router.pump()
        self.b.turn_started(LEAD, self.gw.sent[1]["text"])       # the lead processes the reply (hop 1)
        self.assertEqual(self.b.send(LEAD, OPS, "one more thing", session_id=LEAD)["hop"], 2)


class WatchTests(Base):
    def setUp(self):
        super().setUp()
        self.allow((LEAD, OPS))
        self.b = self.bridge()
        self.b.send(LEAD, OPS, "question")
        self.msg = outbox.listing("sent")[0]
        self.prompt = self.gw.sent[0]["text"]

    def notices(self):
        return [m for b in ("queue", "sent") for m in outbox.listing(b) if m["kind"] == "notice"]

    def test_turn_that_ends_without_answer_notifies_the_sender_once(self):
        self.b.turn_started(OPS, self.prompt)
        self.b.turn_ended(OPS, completed=False, interrupted=True, failed=False)
        self.assertEqual(self.b.watch(), [], "waits a moment: the reply may be getting saved")
        self.clock.sleep(service.NO_REPLY_GRACE_S + 1)
        self.assertEqual(len(self.b.watch()), 1)
        self.assertEqual(self.b.watch(), [])
        notice = self.notices()[0]
        self.assertEqual(notice["to"], LEAD)
        self.assertIn("was interrupted", notice["text"])
        self.assertEqual(self.b.turn_replied(OPS, self.prompt, "too late"), [], "no reply after the notice")

    def test_answer_that_arrives_in_time_suppresses_the_notice(self):
        self.b.turn_started(OPS, self.prompt)
        self.b.turn_ended(OPS, completed=True)
        self.b.turn_replied(OPS, self.prompt, "answer")       # hook order does not matter
        self.clock.sleep(service.NO_REPLY_GRACE_S + 1)
        self.assertEqual(self.b.watch(), [])
        self.assertEqual(self.notices(), [])

    def test_long_silence_is_reported_once(self):
        self.clock.sleep(service.SILENCE_NUDGE_S + 1)
        self.assertEqual(len(self.b.watch()), 1)
        self.assertEqual(self.b.watch(), [])
        self.assertIn("has not started", self.notices()[0]["text"])

    def test_expired_authorization_request_notifies_the_sender(self):
        b = self.bridge()
        b.send(LEAD, LEGACY, "no answer from the user", asker=None)
        self.clock.sleep(outbox.AUTH_TTL_S + 60)
        b.watch()
        texts = [n["text"] for n in self.notices()]
        self.assertTrue(any("expired" in t and "did not authorize" in t for t in texts), texts)

    def test_status_describes_each_stage(self):
        stage = lambda: self.b.status(LEAD)["messages"][0]["stage"]  # noqa: E731
        self.assertIn("has not started", stage())
        self.b.turn_started(OPS, self.prompt)
        self.assertIn("is processing", stage())
        self.b.turn_replied(OPS, self.prompt, "ok")
        self.assertEqual(stage(), "answered")
        self.b.send(LEAD, LEGACY, "not authorized", asker=None)
        status = self.b.status(LEAD)
        self.assertEqual(status["awaiting_authorization"], 1)
        self.assertIn("waiting for the user's authorization", status["messages"][0]["stage"])
        self.assertEqual(self.b.status(OPS)["messages"], [], "each chat sees only its own messages")


class CreateTests(Base):
    def setUp(self):
        super().setUp()
        self.b = self.bridge()

    def test_creates_links_both_ways_and_sends_first_message(self):
        asker = Asker(CREATE)
        res = self.b.create(LEAD, "  Sales   agent ", "You are the sales agent.", asker=asker, cwd="/home/user/x",
                            model=None, skills=["example-skill"])
        self.assertEqual((res["created"], res["sent"], res["to"]["title"]), (True, True, "Sales agent"))
        new_id = res["to"]["id"]
        self.assertEqual(self.gw.created, [{"title": "Sales agent", "cwd": "/home/user/x", "model": None, "skills": ["example-skill"]}])
        policy = core.load_policy()
        self.assertTrue(core.is_allowed(policy, LEAD, new_id) and core.is_allowed(policy, new_id, LEAD))
        self.assertEqual({l["by"] for l in policy["links"]}, {"create"})
        self.assertEqual(self.gw.sent[0]["session_id"], new_id)
        question = asker.asked[0][0]
        self.assertEqual(question["choices"], [CREATE, NO_CREATE])
        self.assertIn("CREATE", question["question"])
        self.assertIn("Sales agent", question["question"])

    def test_nothing_is_created_without_the_users_click(self):
        for asker, code in ((Asker(NO_CREATE), "denied"), (Asker(None, "timed_out"), "awaiting_authorization"),
                            (None, "awaiting_authorization")):
            with self.assertRaises(BridgeError) as cm:
                self.b.create(LEAD, "New agent", "hi", asker=asker)
            self.assertEqual(cm.exception.code, code)
        self.assertEqual((self.gw.created, self.gw.sent, core.load_policy()["links"]), ([], [], []))

    def test_existing_title_is_refused_before_asking(self):
        asker = Asker(CREATE)
        with self.assertRaises(BridgeError) as cm:
            self.b.create(LEAD, "build agent", "hi", asker=asker)
        self.assertEqual((cm.exception.code, asker.asked, self.gw.created), ("title_exists", [], []))

    def test_gateway_reusing_an_old_chat_is_not_treated_as_new(self):
        self.gw.create_count = 12                          # the gateway returned a session that already had messages
        with self.assertRaises(BridgeError) as cm:
            self.b.create(LEAD, "New agent", "hi", asker=Asker(CREATE))
        self.assertEqual((cm.exception.code, self.gw.sent, core.load_policy()["links"]), ("title_exists", [], []))

    def test_bad_title_and_locked_mode(self):
        for title in ("", "ab", "x" * 81):
            with self.assertRaises(BridgeError) as cm:
                self.b.create(LEAD, title, "hi", asker=Asker(CREATE))
            self.assertEqual(cm.exception.code, "title_invalid")
        with core.edit_policy() as policy:
            policy["auth_mode"] = "locked"
        with self.assertRaises(BridgeError) as cm:
            self.b.create(LEAD, "New agent", "hi", asker=Asker(CREATE))
        self.assertEqual(cm.exception.code, "not_allowed")

    def test_gateway_down_is_reported_before_asking(self):
        self.gw.warnings = ["gateway unavailable right now (X)"]
        asker = Asker(CREATE)
        with self.assertRaises(BridgeError) as cm:
            self.b.create(LEAD, "New agent", "hi", asker=asker)
        self.assertEqual((cm.exception.code, asker.asked), ("gateway_unavailable", []))


class ListTests(Base):
    def test_scopes_aliases_and_self_exclusion(self):
        self.allow((LEAD, OPS))
        with core.edit_policy() as policy:
            core.set_alias(policy, "ops", OPS)
        b = self.bridge()
        allowed = b.list_chats(LEAD)
        self.assertEqual([(c["title"], c["alias"], c["allowed"]) for c in allowed["chats"]], [("Build agent", "@ops", True)])
        self.assertEqual(allowed["you"]["id"], LEAD)
        everyone = b.list_chats(LEAD, scope="all")
        self.assertEqual(everyone["total"], 3)
        self.assertNotIn(LEAD, [c["id"] for c in everyone["chats"]])
        self.assertEqual([c["id"] for c in b.list_chats(LEAD, scope="all", query="@ops")["chats"]], [OPS])
        self.assertEqual(b.list_chats(LEAD, scope="all", limit=1)["truncated"], "showing 1 of 3; narrow with query")
        self.assertIn("hint", b.list_chats(OTHER))

    def test_alias_resolves_even_before_authorization(self):
        with core.edit_policy() as policy:
            core.set_alias(policy, "docs", LEGACY)
        self.assertTrue(self.bridge().send(LEAD, "@docs", "hi", asker=Asker(ONCE))["sent"])

    def test_partial_inventory_is_reported(self):
        self.gw.warnings = ["state.db unreadable (X)"]
        self.assertEqual(self.bridge().list_chats(LEAD, scope="all")["warnings"], ["state.db unreadable (X)"])


if __name__ == "__main__":
    unittest.main()
