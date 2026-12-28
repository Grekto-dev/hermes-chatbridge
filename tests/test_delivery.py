"""Durable outbox and delivery router."""
import os
import time
import unittest

from chatbridge import core, hosts, outbox
from chatbridge.core import BridgeError
from chatbridge.router import Router

from helpers import LEAD, LEGACY, OPS, Base, dead_pid


def new(**kw):
    base = dict(kind="message", src=LEAD, src_title="Lead", dst=OPS, dst_title="Ops", text="hi", dst_keys=[OPS])
    base.update(kw)
    return outbox.new(**base)


class OutboxTests(Base):
    def test_new_message_waits_in_queue_and_is_private(self):
        m = new()
        self.assertEqual([x["id"] for x in outbox.queued("pending")], [m["id"]])
        path = outbox.root() / "queue" / f"{m['id']}.json"
        if os.name != "nt":
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertTrue(m["want_reply"])
        self.assertFalse(new(kind="reply")["want_reply"], "only a message asks for a reply; replies and notices are final")

    def test_only_one_process_can_claim(self):
        m = new()
        self.assertIsNotNone(outbox.claim(m["id"], pid=111))
        self.assertIsNone(outbox.claim(m["id"], pid=222))
        self.assertEqual(outbox.queued(), [])

    def test_message_awaiting_authorization_cannot_be_claimed(self):
        m = new(state="awaiting_auth")
        self.assertIsNone(outbox.claim(m["id"]))
        self.assertEqual(outbox.get(m["id"])["state"], "awaiting_auth", "still in the queue, untouched")
        outbox.update_queued(m["id"], state="pending")
        self.assertIsNotNone(outbox.claim(m["id"]))

    def test_release_returns_to_queue_with_attempt_history(self):
        m = outbox.claim(new()["id"])
        outbox.release(m, attempt={"path": "gateway", "result": "gateway_unavailable"})
        back = outbox.queued("pending")[0]
        self.assertEqual(back["attempts"][0]["result"], "gateway_unavailable")
        self.assertEqual(list((outbox.root() / "claimed").glob("*.json")), [])

    def test_finish_moves_to_final_bucket(self):
        m = outbox.claim(new()["id"])
        outbox.finish(m, "sent", "delivered", delivered={"path": "gateway"})
        self.assertEqual(outbox.get(m["id"])["state"], "delivered")
        self.assertEqual((outbox.queued(), list((outbox.root() / "claimed").glob("*.json"))), ([], []))

    def test_mark_once_lets_exactly_one_caller_win(self):
        m = outbox.claim(new()["id"])
        outbox.finish(m, "sent", "delivered")
        self.assertIsNotNone(outbox.mark_once(m["id"], "replied", {"outcome": "answered"}))
        self.assertIsNone(outbox.mark_once(m["id"], "replied", {"outcome": "no_reply"}))
        self.assertEqual(outbox.get(m["id"])["replied"]["outcome"], "answered")
        self.assertIsNone(outbox.mark_once("m-missing00000", "replied", 1))

    def test_turn_that_starts_before_delivery_is_recorded_is_not_lost(self):
        # The gateway may start the destination turn before the deliverer saves "delivered".
        m = outbox.claim(new()["id"])                       # the deliverer still holds the message
        self.assertIsNotNone(outbox.mark_once(m["id"], "turn_started", {"ts": 1}))   # hook from another process
        self.assertIsNotNone(outbox.mark_once(m["id"], "replied", {"outcome": "answered"}))
        outbox.update_sent(m["id"], state="answered", reply_id="m-r")
        done = outbox.finish(m, "sent", "delivered", delivered={"path": "gateway"})
        self.assertEqual(done["turn_started"], {"ts": 1})
        self.assertEqual((done["state"], done["reply_id"]), ("answered", "m-r"))

    def test_recover_requeues_what_a_dead_process_was_delivering(self):
        m = new()
        outbox.claim(m["id"], pid=dead_pid())
        self.assertEqual(outbox.recover(), [(m["id"], "requeued:claimer_died")])
        self.assertEqual(outbox.queued("pending")[0]["attempts"][-1]["result"], "claimer_died")

    def test_recover_leaves_live_claims_alone(self):
        m = new()
        outbox.claim(m["id"], pid=os.getpid())
        self.assertEqual(outbox.recover(), [])
        self.assertEqual(outbox.queued(), [])

    def test_recover_requeues_message_injected_into_a_hub_that_died_before_the_turn(self):
        # A Hub chat's queue is memory only: if the process dies before the turn, the message is gone.
        m = outbox.claim(new()["id"])
        outbox.finish(m, "sent", "delivered", delivered={"path": "hub", "by": dead_pid()})
        self.assertEqual(outbox.recover(), [(m["id"], "requeued:hub_died_before_turn")])
        self.assertEqual(outbox.queued("pending")[0]["id"], m["id"])

    def test_recover_does_not_resend_after_the_turn_started_or_via_gateway(self):
        started = outbox.claim(new()["id"])
        outbox.finish(started, "sent", "delivered", delivered={"path": "hub", "by": dead_pid()}, turn_started={"ts": 1})
        durable = outbox.claim(new()["id"])
        outbox.finish(durable, "sent", "delivered", delivered={"path": "gateway", "by": dead_pid()})
        alive = outbox.claim(new()["id"])
        outbox.finish(alive, "sent", "delivered", delivered={"path": "hub", "by": os.getpid()})
        self.assertEqual(outbox.recover(), [])

    def test_expire_by_state_and_prune_history(self):
        now = time.time()
        waiting, pending, fresh = new(state="awaiting_auth"), new(), new()
        old = now - outbox.AUTH_TTL_S - 10
        for m in (waiting, pending):
            outbox.update_queued(m["id"], created=old)
        gone = outbox.expire(now)
        self.assertEqual({m["id"]: m["expired_from"] for m in gone}, {waiting["id"]: "awaiting_auth", pending["id"]: "pending"})
        self.assertEqual([m["id"] for m in outbox.queued()], [fresh["id"]])
        self.assertEqual(outbox.get(waiting["id"])["state"], "expired")
        dead = outbox.root() / "dead" / f"{waiting['id']}.json"
        os.utime(dead, (now - outbox.KEEP_S - 5,) * 2)
        outbox.expire(now)
        self.assertFalse(dead.exists())


class RouterTests(Base):
    def router(self, role="gateway", inject=None):
        return Router(self.gw, role=role, inject=inject, clock=self.clock, sleep=self.clock.sleep)

    def test_gateway_path_is_idempotent_by_message_id(self):
        m = new(extra={"to_gateway_key": OPS})
        res = self.router().deliver(m["id"])
        self.assertEqual((res["state"], res["path"]), ("delivered", "gateway"))
        self.assertEqual(self.gw.sent[0]["session_id"], OPS)
        self.assertEqual(self.gw.sent[0]["input_id"], m["id"], "resending the same message does not duplicate it in the gateway")
        self.assertIn(f"Msg-ID: {m['id']}", self.gw.sent[0]["text"])
        self.assertEqual(outbox.get(m["id"])["delivered"]["admission_id"], "adm-1")
        self.assertIn(("delivered", "Ops"), self.ledger())

    def test_delivered_message_is_never_sent_twice(self):
        m = new()
        router = self.router()
        router.deliver(m["id"])
        self.assertEqual(router.try_deliver(m["id"])["state"], "delivered")
        router.pump()
        self.assertEqual(len(self.gw.sent), 1)

    def test_hub_delivers_in_process_when_it_holds_the_chat(self):
        calls = []
        def inject(key, text):
            calls.append(key)
            return key == "tip-2"
        m = new(dst=LEGACY, dst_keys=["tip-1", "tip-2", LEGACY])
        res = self.router("hub", inject).deliver(m["id"])
        self.assertEqual((res["state"], res["path"]), ("delivered", "hub"))
        self.assertEqual(calls, ["tip-1", "tip-2"])
        self.assertEqual(self.gw.sent, [], "nothing goes through the gateway when the Hub has the chat")
        self.assertEqual(outbox.get(m["id"])["delivered"]["key"], "tip-2")

    def test_hub_that_does_not_hold_the_chat_passes_and_gateway_delivers(self):
        m = new()
        res = self.router("hub", lambda key, text: False).deliver(m["id"])
        self.assertEqual((res["state"], res["path"]), ("delivered", "gateway"))
        self.assertIn(str(os.getpid()), outbox.get(m["id"])["passes"])

    def test_hub_is_asked_once_unless_it_shows_signs_of_holding_the_chat(self):
        calls = []
        inject = lambda key, text: calls.append(key) or False  # noqa: E731
        self.gw.fail = [BridgeError("gateway_unavailable", "down")] * 3
        m = new()
        router = self.router("hub", inject)
        for _ in range(3):
            router.try_deliver(m["id"], force=True)
        self.assertEqual(len(calls), 1, "each question that misses writes a warning to the Hermes log")
        self.set_leases([{"session_id": OPS, "pid": os.getpid(), "surface": "desktop"}])
        router.try_deliver(m["id"], force=True)
        self.assertEqual(len(calls), 2, "with a lease held by this process, it is worth asking again")

    def test_gateway_waits_until_every_live_hub_has_answered(self):
        hub = self.other_process()
        self.announce_hub(hub)
        m = new()
        router = self.router()
        res = router.deliver(m["id"], wait_s=1.0)
        self.assertEqual((res["state"], res["why"], res["hubs"]), ("pending", "waiting_hub", [hub]))
        self.assertEqual(self.gw.sent, [])
        outbox.note_pass(m["id"], hub)                      # the Hub said "not mine"
        self.assertEqual(router.deliver(m["id"])["state"], "delivered")

    def test_stale_hub_announcement_does_not_block_delivery(self):
        hub = self.other_process()
        self.announce_hub(hub)
        path = hosts.hosts_dir() / f"{hub}.json"
        core.write_json_atomic(path, {"pid": hub, "role": "hub", "start": hosts.proc_start(hub), "ts": time.time() - 60})
        self.assertEqual(self.router().deliver(new()["id"])["state"], "delivered")

    def test_never_starts_a_gateway_turn_while_a_legacy_backend_is_mid_turn(self):
        # Running-turn marker of a backend without the plugin (or whose injection failed).
        backend = self.other_process()
        self.set_turns({OPS: {"writer_pid": backend, "started_at": 1.0, "prompt": "secret"}})
        m = new()
        router = self.router()
        res = router.deliver(m["id"])
        self.assertEqual((res["state"], res["why"], res["pid"]), ("pending", "hub_turn_running", backend))
        self.assertEqual(self.gw.sent, [], "two turns would run in parallel in the same conversation")
        self.assertNotIn("secret", str(outbox.get(m["id"])), "the marker's prompt is never copied")
        self.set_turns({})                                  # the turn ended
        self.clock.sleep(5)
        self.assertEqual([c["state"] for c in router.pump()], ["delivered"])

    def test_marker_left_by_a_dead_backend_does_not_block(self):
        self.set_turns({OPS: {"writer_pid": dead_pid(), "started_at": 1.0}})
        self.assertEqual(self.router().deliver(new()["id"])["state"], "delivered")

    def test_transient_refusal_keeps_the_message_and_backs_off(self):
        for code in ("held_by_desktop", "gateway_unavailable", "gateway_timeout", "submit_refused"):
            self.gw.fail = [BridgeError(code, f"reason {code}")]
            m = new()
            router = self.router()
            res = router.deliver(m["id"])
            self.assertEqual((res["state"], res["why"]), ("pending", code))
            rec = outbox.get(m["id"])
            self.assertEqual(rec["last_error"]["code"], code)
            self.assertGreater(rec["next_try"], self.clock())
            self.assertEqual(router.pump(), [], "respects the interval between attempts")
            self.clock.sleep(70)
            self.assertEqual([c["state"] for c in router.pump()], ["delivered"], code)

    def test_backoff_grows_and_is_capped(self):
        self.gw.fail = [BridgeError("gateway_unavailable", "down")] * 9
        m = new()
        router, waits = self.router(), []
        for _ in range(9):
            router.try_deliver(m["id"], force=True)
            waits.append(round(outbox.get(m["id"])["next_try"] - self.clock()))
        self.assertEqual(waits[:6], [2, 4, 8, 16, 32, 60])
        self.assertEqual(max(waits), 60)

    def test_permanent_refusal_is_final_and_logged(self):
        self.gw.fail = [BridgeError("resume_refused", "will not open")]
        m = new()
        res = self.router().deliver(m["id"])
        self.assertEqual((res["state"], res["why"]), ("failed", "resume_refused"))
        self.assertEqual(outbox.queued(), [])
        self.assertIn(("failed:resume_refused", "Ops"), self.ledger())

    def test_tries_the_other_ids_of_the_same_conversation(self):
        self.gw.unknown = {"tip-new"}
        m = new(dst_keys=["tip-new", OPS], extra={"to_gateway_key": "tip-new"})
        self.assertEqual(self.router().deliver(m["id"])["state"], "delivered")
        self.assertEqual(self.gw.sent[0]["session_id"], OPS)
        self.gw.unknown = {"a", "b"}
        gone = new(dst_keys=["a", "b"])
        self.assertEqual(self.router().deliver(gone["id"])["why"], "session_not_found")

    def test_one_bad_message_does_not_stop_the_queue(self):
        bad, good = new(), new()
        path = outbox.root() / "queue" / f"{bad['id']}.json"
        broken = outbox.get(bad["id"])
        broken["to_keys"] = None
        broken["to"] = None
        core.write_json_atomic(path, broken)
        changed = self.router().pump()
        self.assertIn(good["id"], [c["id"] for c in changed])

    def test_unknown_or_unauthorized_message_is_left_alone(self):
        self.assertEqual(self.router().try_deliver("m-missing00000"), {"state": "missing"})
        waiting = new(state="awaiting_auth")
        self.assertEqual(self.router().deliver(waiting["id"])["state"], "awaiting_auth")
        self.assertEqual(self.gw.sent, [], "nothing leaves without the user's authorization")


if __name__ == "__main__":
    unittest.main()
