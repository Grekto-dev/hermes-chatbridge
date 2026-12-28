"""High-level chatbridge operations, independent of where they run (plugin, CLI, tests).

- ``Bridge.send`` / ``create`` / ``list_chats`` / ``status``: what the agent's tools do.
- ``Bridge.turn_started`` / ``turn_replied`` / ``turn_ended``: the life cycle of a turn triggered by a
  bridge message; this is where the AUTOMATIC REPLY to the sender comes from.
- ``Bridge.requests`` / ``decide``: pending authorizations, for the user (``/bridge``, CLI).

Authorization: the first time for each pair (source → destination) the user decides, on a choice card
opened in the source chat. The agent cannot answer that card. Without an answer, the message is kept and
goes out on its own once the user authorizes it by any route.
"""
from __future__ import annotations

import time
from pathlib import Path

from . import core, hosts, inventory, outbox
from .core import BridgeError
from .gateway import run_sync
from .inventory import partial_hint, session_keys

ALWAYS, BOTH, ONCE, DENY = "Always allow", "Allow both ways", "This message only", "Deny"
CREATE, NO_CREATE = "Create the chat", "Deny"
REASK_AFTER_S = 600        # do not reopen the card for the same pair sooner than this if nobody answered
MAX_AWAITING_PER_PAIR = 5
NO_REPLY_GRACE_S = 15      # turn ended without an answer: wait this long before telling the sender
SILENCE_NUDGE_S = 30 * 60  # delivered this long ago with no answer: tell the sender once

_STATE_NOTE = {
    "ended": "The conversation was closed; it is reopened to process the message.",
    "offline": "The conversation was out of the gateway's memory; the gateway restores it to process the message.",
    "running": "The destination is in the middle of a turn; the message joins its queue and is processed next.",
}


def gateway_key(row: dict) -> str:
    """Id the gateway uses to open the conversation: the current tip of the lineage."""
    if {"live", "stored"} & set(row.get("origins") or []):
        return core.row_id(row)
    lineage = row.get("lineage") or []
    return lineage[-1] if lineage else core.row_id(row)


def _preview(text: str, limit: int = 240) -> str:
    flat = " ".join((text or "").split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _answer(reply, labels: list[str]) -> tuple[str | None, str]:
    """(chosen label | None, free text or the reason there is no choice)."""
    if not isinstance(reply, dict):
        return None, "no answer"
    outcome = str(reply.get("outcome") or "")
    answers = reply.get("answers") or {}
    raw = answers.get("q0") if isinstance(answers, dict) else None
    if not isinstance(raw, str) or not raw.strip():
        return None, {"timed_out": "the user did not answer in time", "undelivered": "no one was viewing the chat",
                      "cancelled": "the user closed the card without choosing"}.get(outcome, "no answer")
    typed = raw.strip().casefold()
    for label in labels:
        if typed == label.casefold() or typed.startswith(label.casefold() + " "):
            return label, ""
    return None, f"the user replied with free text instead of choosing: “{_preview(raw, 300)}”"


class Bridge:
    def __init__(self, gw, router, *, clock=time.time, on_enqueue=None):
        self.gw, self.router, self.clock = gw, router, clock
        self.on_enqueue = on_enqueue or (lambda: None)   # wakes the process's worker
        self.turns: dict[str, dict] = {}                 # session_id -> turn triggered by the bridge

    # ── inventory and identity ───────────────────────────────────────────────
    def _inventory(self):
        return run_sync(self.gw.inventory(), timeout=45)

    @staticmethod
    def _find(rows: list[dict], sid: str) -> dict | None:
        return next((r for r in rows if sid in session_keys(r)), None)

    def _sender(self, rows: list[dict], sender: str) -> dict:
        """Row of the calling chat. ``sender`` comes from Hermes itself (the turn's conversation id), so it is
        accepted even if the inventory does not list it yet (a just-created chat, for example)."""
        sender = (sender or "").strip()
        if not sender:
            raise BridgeError("sender_unknown", "Could not identify the calling chat.")
        row = self._find(rows, sender)
        seen = set()
        while row is None and sender not in seen:  # child session (subagent): walk up to the conversation
            seen.add(sender)
            meta = inventory.lookup_session(sender)
            if not meta:
                break
            parent = meta.get("parent_session_id")
            if not parent:
                row = {"id": meta["id"], "session_id": meta["id"], "title": meta.get("title") or "", "origins": ["db"],
                       "lineage": [], "state": "loaded", "running": True}
                break
            sender = parent
            row = self._find(rows, sender)
        if row is None:
            row = {"id": sender, "session_id": sender, "title": "", "origins": [], "lineage": [], "state": "loaded",
                   "running": True}
        return row

    def _resolve(self, to: str, rows: list[dict], policy: dict, me: dict, warnings: list[str]) -> dict:
        me_c = core.canon(me)
        others = [r for r in rows if core.canon(r) != me_c]
        allowed = core.allowed_targets(policy, me_c)
        aliases = policy.get("aliases") or {}
        if (to or "").strip().startswith("@"):
            return core.resolve_session(to, others, aliases=aliases)
        try:  # allowed chats first: a short query keeps finding the allowed one even if other titles contain it
            return core.resolve_session(to, others, allowed=allowed)
        except BridgeError as exc:
            if exc.code == "target_ambiguous":
                raise
        if policy.get("auth_mode") == "locked":
            raise BridgeError("not_allowed", "No ALLOWED chat matches that destination, and the policy is locked: "
                              "only the user allows paths (`/bridge` or `chatbridge allow`)."
                              f"{partial_hint(warnings)}")
        try:
            return core.resolve_session(to, others)
        except BridgeError as exc:
            if exc.code == "target_not_found":
                exc.message += (" Use chat_list with scope=\"all\" to see the existing chats, or chat_create "
                                f"to create a new one.{partial_hint(warnings)}")
            raise

    def _hop(self, session_ids: list[str]) -> int:
        """Hop of this chat's next message: 1 in a user turn; n+1 in a turn triggered by the bridge."""
        ctx = next((self.turns[s] for s in session_ids if s in self.turns), None)
        return int(ctx["hop"]) + 1 if ctx else 1

    # ── list ─────────────────────────────────────────────────────────────────
    def list_chats(self, sender: str, scope: str = "allowed", query: str = "", limit: int = 50) -> dict:
        inv = self._inventory()
        rows, warnings = inv.rows, inv.warnings
        policy = core.load_policy()
        me = self._sender(rows, sender)
        me_c = core.canon(me)
        allowed = core.allowed_targets(policy, me_c)
        q = (query or "").casefold()
        limit = max(1, min(int(limit or 50), 200))
        out = []
        for r in rows:
            rc = core.canon(r)
            if rc == me_c or (scope != "all" and rc not in allowed):
                continue
            alias = core.alias_of(policy, rc)
            if q and q not in (r.get("title") or "").casefold() and q.lstrip("@") != (alias or ""):
                continue
            item = {"id": core.row_id(r), "title": r.get("title") or "", "state": r.get("state"),
                    "allowed": rc in allowed}
            if alias:
                item["alias"] = "@" + alias
            if r.get("deliverable") is False:
                item["note"] = ("legacy-id chat in use by a Hub backend without the plugin: the message stays "
                                "queued until it releases the chat")
            out.append(item)
        res = {"you": {"id": core.row_id(me), "title": me.get("title") or "",
                       **({"alias": "@" + a} if (a := core.alias_of(policy, me_c)) else {})},
               "scope": scope, "total": len(out), "chats": out[:limit],
               "auth": ("on the first message to a chat that is not allowed yet, the user decides on a card"
                        if policy["auth_mode"] == "ask" else "locked: only the user allows paths")}
        if len(out) > limit:
            res["truncated"] = f"showing {limit} of {len(out)}; narrow with query"
        if warnings:
            res["warnings"] = warnings
        if not out and scope != "all":
            res["hint"] = "No destination allowed yet. Use scope=\"all\" to see every chat."
        return res

    # ── authorization ────────────────────────────────────────────────────────
    def _ask(self, asker, question: str, labels: list[str]) -> tuple[str | None, str]:
        if asker is None:
            return None, "this chat has no way to show the authorization card right now"
        try:
            reply = asker([{"qid": "q0", "question": question, "choices": labels, "multi_select": False}])
        except Exception as exc:  # noqa: BLE001 - a card that fails counts as "no answer"
            return None, f"the authorization card failed ({type(exc).__name__})"
        return _answer(reply, labels)

    def _should_ask(self, src: str, dst: str, now: float) -> bool:
        waiting = [m for m in outbox.queued("awaiting_auth") if m.get("from") == src and m.get("to") == dst]
        if len(waiting) >= MAX_AWAITING_PER_PAIR:
            raise BridgeError("awaiting_authorization", "Several messages from this chat to the same destination are "
                              "already waiting for the user's authorization; send no more until they decide (`/bridge`).")
        asked = [float(m.get("asked") or 0) for m in waiting]
        return not asked or now - max(asked) > REASK_AFTER_S

    def _grant(self, decision: str, src: str, dst: str, by: str) -> None:
        if decision in (ALWAYS, BOTH):
            with core.edit_policy() as policy:
                core.add_link(policy, src, dst, by=by)
                if decision == BOTH:
                    core.add_link(policy, dst, src, by=by)

    # ── send ─────────────────────────────────────────────────────────────────
    def send(self, sender: str, to: str, message: str, *, want_reply: bool = True, asker=None,
             session_id: str = "") -> dict:
        now = self.clock()
        policy = core.load_policy()
        inv = self._inventory()
        rows, warnings = inv.rows, inv.warnings
        me = self._sender(rows, sender)
        me_c, me_title = core.canon(me), me.get("title") or ""
        entry = {"ts": now, "from": me_c, "from_title": me_title}
        try:
            target = self._resolve(to, rows, policy, me, warnings)
            tgt_c = core.canon(target)
            entry.update(to=tgt_c, to_title=target.get("title") or "")
            hop = self._hop([session_id, *session_keys(me)])
            authorized = core.is_allowed(policy, me_c, tgt_c)
            core.check_send(policy, core.read_ledger(), me_c, tgt_c, message, hop=hop, authorized=True)
            if not authorized and policy["auth_mode"] == "locked":
                raise BridgeError("not_allowed", "Send not authorized: the policy is locked and the user has not "
                                  "allowed this path yet (`/bridge` or `chatbridge allow`).")
            ask = not authorized and self._should_ask(me_c, tgt_c, now)
        except BridgeError as exc:
            core.append_ledger({**entry, "status": f"refused:{exc.code}"})
            raise
        msg = outbox.new(kind="message", src=me_c, src_title=me_title, dst=tgt_c, dst_title=target.get("title") or "",
                         text=message, hop=hop, want_reply=want_reply, dst_keys=session_keys(target),
                         state="pending" if authorized else "awaiting_auth",
                         extra={"from_keys": session_keys(me), "from_gateway_key": gateway_key(me),
                                "to_gateway_key": gateway_key(target), **({} if authorized else {"asked": now if ask else 0})})
        base = {"message_id": msg["id"], "to": {"id": core.row_id(target), "title": target.get("title") or ""}, "hop": hop}
        if not authorized:
            decision, why = (self._ask(asker, self._question(me_title, target.get("title") or "", message),
                                       [ALWAYS, BOTH, ONCE, DENY]) if ask
                             else (None, "the card was already shown a moment ago and nobody answered"))
            if decision == DENY:
                outbox.finish(msg, "dead", "denied")
                core.append_ledger({**entry, "id": msg["id"], "status": "refused:denied"})
                raise BridgeError("denied", "The user DENIED sending to this chat. Do not try again, here or by any "
                                  "other route; tell them the message was not sent.")
            if decision is None:
                core.append_ledger({**entry, "id": msg["id"], "status": "awaiting_auth"})
                return {"ok": True, "sent": False, "status": "awaiting_authorization", **base,
                        "summary": ("The message has NOT been sent yet: the user still has to authorize this path "
                                    f"({why}). It is stored and goes out on its own once they do: through the card, "
                                    "by typing /bridge in any chat, or with `chatbridge approve` in the terminal. "
                                    "Tell the user; do not resend the same message.")}
            self._grant(decision, me_c, tgt_c, by="click")
            outbox.update_queued(msg["id"], state="pending", auth={"decision": decision, "ts": self.clock(), "by": "click"})
        core.append_ledger({**entry, "id": msg["id"], "hop": hop, "chars": len(message), "status": "queued"})
        return self._dispatch(msg["id"], base, target, warnings, want_reply)

    @staticmethod
    def _question(src_title: str, dst_title: str, message: str) -> str:
        return ("chatbridge · authorization\n"
                f"The chat “{src_title or '(untitled)'}” wants to send a message to the chat "
                f"“{dst_title or '(untitled)'}”.\n\nPreview: “{_preview(message)}”\n\n"
                f"“{ALWAYS}” allows this direction from now on; “{BOTH}” also allows the way back.")

    def _dispatch(self, msg_id: str, base: dict, target: dict, warnings: list[str], want_reply: bool) -> dict:
        res = self.router.deliver(msg_id)
        self.on_enqueue()
        state = target.get("state") or "loaded"
        out = {"ok": True, **base, "target_state": state}
        if res.get("state") == "delivered":
            out.update(sent=True, status="delivered", via=res.get("path"))
            out["summary"] = ("Message delivered. " + (
                "The destination's reply will arrive ON ITS OWN, as a new message in this chat, when it finishes: "
                "do not wait for it in this turn, do not resend and do not ask again."
                if want_reply else "The destination will not reply (want_reply=false)."))
            if state in _STATE_NOTE:
                out["state_note"] = _STATE_NOTE[state]
        elif res.get("state") == "failed":
            raise BridgeError(res.get("why") or "delivery_failed",
                              f"Delivery failed permanently: {res.get('message') or res.get('why')}")
        else:
            from .router import WHY
            why = res.get("why") or "pending"
            out.update(sent=False, status="queued", why=why)
            out["summary"] = ("Message accepted, but NOT delivered YET: " + WHY.get(why, why) +
                              ". It stays in the queue and is delivered on its own; if it takes long, tell the user "
                              "why. Do not resend.")
        if warnings:
            out["warnings"] = warnings
        return out

    # ── create chat ──────────────────────────────────────────────────────────
    def create(self, sender: str, title: str, message: str, *, asker=None, session_id: str = "",
               want_reply: bool = True, **options) -> dict:
        now = self.clock()
        title = " ".join((title or "").split())
        if not 3 <= len(title) <= 80:
            raise BridgeError("title_invalid", "Give the new chat a title of 3 to 80 characters.")
        policy = core.load_policy()
        inv = self._inventory()
        rows, warnings = inv.rows, inv.warnings
        if any("gateway unavailable" in w for w in warnings):
            raise BridgeError("gateway_unavailable", "The gateway is down or restarting; a chat cannot be created "
                              "right now. Try again shortly.")
        me = self._sender(rows, sender)
        me_c, me_title = core.canon(me), me.get("title") or ""
        entry = {"ts": now, "from": me_c, "from_title": me_title, "to_title": title}
        try:
            if any((r.get("title") or "").casefold() == title.casefold() for r in rows):
                raise BridgeError("title_exists", f"A chat called “{title}” already exists. Use chat_send to talk "
                                  "to it; to create another one, choose a different title.")
            hop = self._hop([session_id, *session_keys(me)])
            core.check_send(policy, core.read_ledger(), me_c, "(new)", message, hop=hop, authorized=True)
            if policy["auth_mode"] == "locked":
                raise BridgeError("not_allowed", "The policy is locked: only the user creates chats this way.")
        except BridgeError as exc:
            core.append_ledger({**entry, "status": f"refused:{exc.code}"})
            raise
        decision, why = self._ask(asker, (
            "chatbridge · create chat\n"
            f"The chat “{me_title or '(untitled)'}” wants to CREATE a new chat called “{title}” and talk to it "
            f"(both ways).\n\nFirst message: “{_preview(message)}”"), [CREATE, NO_CREATE])
        if decision != CREATE:
            code = "denied" if decision == NO_CREATE else "awaiting_authorization"
            core.append_ledger({**entry, "status": f"refused:{code}"})
            raise BridgeError(code, "The user DENIED creating the chat. Do not try again, here or by any other route."
                              if decision == NO_CREATE else
                              f"The chat was NOT created: creating it takes the user's click and {why}. "
                              "Ask them to keep an eye on this chat and try again.")
        made = run_sync(self.gw.create(title, **options), timeout=45)
        if made.get("message_count"):
            raise BridgeError("title_exists", f"The gateway already had a chat called “{title}”; nothing was created.")
        new_id = made["session_id"]
        self._grant(BOTH, me_c, new_id, by="create")
        msg = outbox.new(kind="message", src=me_c, src_title=me_title, dst=new_id, dst_title=title, text=message,
                         hop=hop, want_reply=want_reply, dst_keys=[new_id], state="pending",
                         extra={"from_keys": session_keys(me), "from_gateway_key": gateway_key(me),
                                "to_gateway_key": new_id, "auth": {"decision": CREATE, "ts": self.clock(), "by": "click"}})
        core.append_ledger({**entry, "id": msg["id"], "to": new_id, "hop": hop, "chars": len(message),
                            "status": "queued", "created_chat": True})
        base = {"message_id": msg["id"], "to": {"id": new_id, "title": title}, "hop": hop, "created": True}
        return self._dispatch(msg["id"], base, {"state": "loaded"}, warnings, want_reply)

    # ── status ───────────────────────────────────────────────────────────────
    def status(self, sender: str, message_id: str = "", limit: int = 10) -> dict:
        inv = self._inventory()
        me_c = core.canon(self._sender(inv.rows, sender))
        mine = [m for b in ("queue", "claimed", "sent", "dead") for m in outbox.listing(b)
                if m.get("from") == me_c and m.get("kind") == "message"]
        mine.sort(key=lambda m: m.get("created", 0), reverse=True)
        if message_id:
            mine = [m for m in mine if m["id"] == message_id.strip()]
        return {"messages": [describe(m, self.clock()) for m in mine[: max(1, min(int(limit or 10), 30))]],
                "awaiting_authorization": sum(1 for m in mine if m.get("state") == "awaiting_auth")}

    # ── turn life cycle (hooks) ──────────────────────────────────────────────
    @staticmethod
    def _is_target(session_id: str, rec: dict) -> bool:
        """Is ``session_id`` the destination chat of ``rec`` itself? (And not another session that merely QUOTES
        the envelope, such as a subagent that got the text in its goal.) Accepts new ids of the same
        conversation (rotation)."""
        keys = set(rec.get("to_keys") or []) | {rec.get("to")}
        seen: set[str] = set()
        while session_id and session_id not in seen and len(seen) < 8:
            if session_id in keys:
                return True
            seen.add(session_id)
            meta = inventory.lookup_session(session_id)
            if not meta or meta.get("source") == "subagent":
                return False
            session_id = meta.get("parent_session_id") or ""
        return False

    def turn_started(self, session_id: str, user_message) -> dict | None:
        self.turns.pop(session_id, None)
        hits = []
        for env in core.find_envelopes(user_message):
            rec = outbox.get(env["id"])
            # "pending" here = still in the deliverer's hands: the turn may start before the final record.
            if rec is None or rec.get("state") not in ("pending", "delivered", "answered"):
                continue
            if not self._is_target(session_id, rec):
                continue
            outbox.mark_once(env["id"], "turn_started", {"ts": self.clock(), "session": session_id})
            hits.append(rec)
        if not hits:
            return None
        ctx = {"ids": [r["id"] for r in hits], "hop": max(int(r.get("hop") or 1) for r in hits)}
        self.turns[session_id] = ctx
        return ctx

    def turn_replied(self, session_id: str, user_message, response) -> list[str]:
        """The turn ended well: send the final answer back to the sender of each message that triggered it."""
        policy = core.load_policy()
        sent = []
        for env in core.find_envelopes(user_message):
            if env["kind"] != "message":
                continue
            rec = outbox.get(env["id"])
            if rec is None or not rec.get("want_reply") or rec.get("state") not in ("pending", "delivered"):
                continue
            if not self._is_target(session_id, rec):
                continue
            if outbox.mark_once(env["id"], "replied", {"ts": self.clock(), "outcome": "answered"}) is None:
                continue
            text = (response or "").strip() if isinstance(response, str) else ""
            reply = self._reply(rec, text or "(the destination ended the turn without writing anything)", int(policy["max_message_chars"]))
            outbox.update_sent(env["id"], state="answered", reply_id=reply["id"])
            sent.append(reply["id"])
        if sent:
            self.on_enqueue()
        return sent

    def _reply(self, rec: dict, text: str, limit: int) -> dict:
        if len(text) > limit:
            path = core.ensure_dir(core.state_dir() / "replies") / f"{rec['id']}.md"
            path.write_text(text, encoding="utf-8")
            path.chmod(0o600)
            text = (text[: limit - 400].rstrip() + f"\n\n[… long reply cut here; the full text ({len(text)} "
                    f"characters) is at {path}]")
        reply = outbox.new(kind="reply", src=rec["to"], src_title=rec.get("to_title") or "", dst=rec["from"],
                           dst_title=rec.get("from_title") or "", text=text, hop=int(rec.get("hop") or 1),
                           in_reply_to=rec["id"], dst_keys=rec.get("from_keys") or [rec["from"]], state="pending",
                           extra={"to_gateway_key": rec.get("from_gateway_key")})
        core.append_ledger({"ts": self.clock(), "id": reply["id"], "kind": "reply", "from": rec["to"],
                            "from_title": rec.get("to_title"), "to": rec["from"], "to_title": rec.get("from_title"),
                            "hop": rec.get("hop"), "in_reply_to": rec["id"], "chars": len(text), "status": "reply"})
        return reply

    def turn_ended(self, session_id: str, **outcome) -> None:
        ctx = self.turns.pop(session_id, None)
        for mid in (ctx or {}).get("ids", []):
            outbox.mark_once(mid, "turn_ended", {"ts": self.clock(), **{k: v for k, v in outcome.items()
                                                                     if isinstance(v, (bool, str, int, float))}})

    def notice(self, rec: dict, text: str) -> dict:
        """Automatic bridge notice to the chat that sent ``rec``."""
        msg = outbox.new(kind="notice", src="chatbridge", src_title="chatbridge", dst=rec["from"],
                         dst_title=rec.get("from_title") or "", text=text, hop=int(rec.get("hop") or 1),
                         in_reply_to=rec["id"], dst_keys=rec.get("from_keys") or [rec["from"]], state="pending",
                         want_reply=False, extra={"to_gateway_key": rec.get("from_gateway_key")})
        core.append_ledger({"ts": self.clock(), "id": msg["id"], "kind": "notice", "to": rec["from"],
                            "to_title": rec.get("from_title"), "in_reply_to": rec["id"], "status": "notice"})
        return msg

    def watch(self) -> list[str]:
        """Periodic pass: tell the sender about what will not get (or is taking long to get) a reply."""
        now, out = self.clock(), []
        for rec in outbox.listing("sent"):
            if rec.get("kind") != "message" or not rec.get("want_reply") or rec.get("replied"):
                continue
            where = f"The chat “{rec.get('to_title') or rec.get('to')}”"
            ended = rec.get("turn_ended")
            if ended and now - float(ended.get("ts") or now) > NO_REPLY_GRACE_S:
                if outbox.mark_once(rec["id"], "replied", {"ts": now, "outcome": "no_reply"}):
                    how = ("was interrupted" if ended.get("interrupted") else "failed" if ended.get("failed")
                           else "ended without a reply")
                    out.append(self.notice(rec, f"{where} received your message {rec['id']}, but its turn {how}. "
                                                "No reply will come for this message; if you still need one, send it "
                                                "again or tell the user.")["id"])
            elif not ended and now - float((rec.get("delivered") or {}).get("ts") or now) > SILENCE_NUDGE_S:
                if outbox.mark_once(rec["id"], "nudged", now):
                    stage = "is working on it" if rec.get("turn_started") else "has not started processing it yet"
                    out.append(self.notice(rec, f"{where} received your message {rec['id']} more than "
                                                f"{SILENCE_NUDGE_S // 60} minutes ago and {stage}. The reply will arrive "
                                                "on its own if it finishes; this is just so you do not wait in silence.")["id"])
        for msg in outbox.expire(now):
            if msg.get("kind") == "message" and msg.get("from_keys"):
                was = "the user did not authorize it in time" if msg.get("expired_from") == "awaiting_auth" else "it could not be delivered"
                out.append(self.notice(msg, f"Your message {msg['id']} to “{msg.get('to_title')}” expired: {was}. "
                                            "It was discarded.")["id"])
        if out:
            self.on_enqueue()
        return out

    # ── pending authorizations (user) ────────────────────────────────────────
    def requests(self) -> list[dict]:
        pairs: dict[tuple, dict] = {}
        for m in outbox.queued("awaiting_auth"):
            item = pairs.setdefault((m["from"], m["to"]), {"from": m["from"], "from_title": m.get("from_title") or "",
                                                           "to": m["to"], "to_title": m.get("to_title") or "",
                                                           "messages": [], "since": m.get("created")})
            item["messages"].append({"id": m["id"], "preview": _preview(m.get("text") or "", 160)})
        return sorted(pairs.values(), key=lambda p: p["since"] or 0)

    def decide(self, src: str, dst: str, decision: str, by: str = "user") -> dict:
        """Apply the user's decision to a pair with waiting messages. ``decision``: ALWAYS|BOTH|ONCE|DENY."""
        if decision not in (ALWAYS, BOTH, ONCE, DENY):
            raise BridgeError("decision_invalid", "Unknown decision.")
        waiting = [m for m in outbox.queued("awaiting_auth") if m.get("from") == src and m.get("to") == dst]
        self._grant(decision, src, dst, by=by)
        released, denied = [], []
        for m in waiting:
            if decision == DENY:
                outbox.finish(m, "dead", "denied")
                denied.append(m["id"])
                self.notice(m, f"The user DENIED sending your message {m['id']} to “{m.get('to_title')}”. "
                               "It was discarded; do not try again, here or by any other route.")
            else:
                outbox.update_queued(m["id"], state="pending", auth={"decision": decision, "ts": self.clock(), "by": by})
                core.append_ledger({"ts": self.clock(), "id": m["id"], "from": src, "from_title": m.get("from_title"),
                                    "to": dst, "to_title": m.get("to_title"), "hop": m.get("hop"),
                                    "chars": len(m.get("text") or ""), "status": "queued", "authorized_by": by})
                released.append(m["id"])
        for mid in released:
            self.router.try_deliver(mid, force=True)
        self.on_enqueue()
        return {"decision": decision, "released": released, "denied": denied}


def describe(m: dict, now: float | None = None) -> dict:
    """Readable summary of where a message stands."""
    now = time.time() if now is None else now
    state = m.get("state")
    if state == "awaiting_auth":
        stage = "waiting for the user's authorization"
    elif state == "pending":
        err = (m.get("last_error") or {}).get("message")
        stage = "queued, not yet delivered" + (f" ({err})" if err else "")
    elif state in ("delivered", "answered"):
        reply = m.get("replied") or {}
        if reply.get("outcome") == "answered":
            stage = "answered"
        elif reply.get("outcome") == "no_reply":
            stage = "delivered; the destination turn ended without a reply"
        elif m.get("turn_started"):
            stage = "delivered; the destination is processing it"
        else:
            stage = "delivered; the destination has not started processing it yet"
    else:
        stage = {"denied": "denied by the user", "expired": "expired", "failed": "failed"}.get(str(state), str(state))
        if m.get("error"):
            stage += f" ({m['error'].get('message')})"
    out = {"id": m["id"], "to": m.get("to_title") or m.get("to"), "stage": stage,
           "age_s": int(now - float(m.get("created") or now)), "hop": m.get("hop")}
    if m.get("delivered"):
        out["via"] = m["delivered"].get("path")
    if m.get("reply_id"):
        out["reply_id"] = m["reply_id"]
    return out


def replies_dir() -> Path:
    return core.state_dir() / "replies"


__all__ = ["Bridge", "describe", "gateway_key", "ALWAYS", "BOTH", "ONCE", "DENY", "CREATE", "NO_CREATE", "hosts"]
