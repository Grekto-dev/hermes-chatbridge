"""Delivery router: decides WHICH WAY an outbox message reaches the destination chat.

Rules (each one exists because of an observed defect):

1. **Inside the Hub** when the current process is a Hub backend that has the conversation loaded.
   Each Hub chat's queue lives in that backend's memory; only it can queue behind the turn in
   progress, and only it can talk to a legacy-id chat that it holds itself (the gateway refuses
   with ``runtime_coordination_required``).
2. **Through the gateway** (``session.resume`` + ``prompt.submit``, durable queue) in every other case,
   but only after every Hub with the plugin said "that conversation is not mine", and NEVER while a
   legacy backend is in the middle of a turn of the same conversation (two turns would run in parallel).
3. What cannot be delivered now **stays in the queue** and is retried; nothing is silently dropped.

A single process delivers each message (``outbox.claim``), and gateway delivery is idempotent
(``input_id`` = message id).
"""
from __future__ import annotations

import os
import time

from . import core, hosts, outbox
from .core import BridgeError
from .gateway import run_sync

# Gateway refusals that clear up on their own: the message waits in the queue.
TRANSIENT = {"held_by_desktop", "gateway_unavailable", "gateway_timeout", "submit_refused"}
WHY = {
    "waiting_hub": "waiting for the Hub backend to say whether it has this chat open",
    "hub_turn_running": "the chat is in the middle of a turn in a Hub backend without the chatbridge plugin; the "
                        "message goes in as soon as that turn ends",
    "held_by_desktop": "legacy-id chat in use by a Hub backend without the chatbridge plugin; the message goes in "
                       "when it releases the chat",
    "gateway_unavailable": "gateway down or restarting; the message goes in when it is back",
    "gateway_timeout": "the gateway did not answer in time; retrying shortly",
    "submit_refused": "the gateway refused to queue it for now; retrying shortly",
    "busy": "another process is delivering this message right now",
    "backoff": "waiting for the interval between attempts",
}


class Router:
    def __init__(self, gw, *, role: str = "other", inject=None, clock=time.time, sleep=time.sleep):
        self.gw, self.role, self.inject = gw, role, inject
        self.clock, self.sleep = clock, sleep
        self.pid = os.getpid()

    # ── one attempt ──────────────────────────────────────────────────────────
    def try_deliver(self, msg_id: str, *, force: bool = False) -> dict:
        msg = outbox.get(msg_id)
        if msg is None:
            return {"state": "missing"}
        if msg.get("state") != "pending":
            return self._view(msg)
        now = self.clock()
        in_backoff = not force and float(msg.get("next_try") or 0) > now
        keys = list(msg.get("to_keys") or [msg["to"]])
        policy = core.load_policy()
        text = core.build_envelope(msg, int(policy["max_hops"]))
        turns = hosts.read_running_turns()
        running = hosts.running_in_legacy_backend(keys, turns)

        # The Hub answers "is it mine?" even during the interval between attempts: its answer is what
        # opens (or makes unnecessary) the gateway path for the other processes.
        if self.role == "hub" and self.inject is not None and self._may_hold(msg, keys, running):
            claimed = outbox.claim(msg_id, self.pid)
            if claimed is None:
                return {"state": "pending", "why": "busy"}
            hit = self._inject(keys, text)
            if hit:
                done = outbox.finish(claimed, "sent", "delivered", pid=self.pid,
                                     delivered={"ts": now, "path": "hub", "by": self.pid, "key": hit})
                self._log(done, "delivered", path="hub")
                return self._view(done)
            claimed.setdefault("passes", {})[str(self.pid)] = now
            outbox.release(claimed, attempt={"by": self.pid, "path": "hub", "result": "not_here"}, pid=self.pid)
            msg = claimed
        if in_backoff:
            return {"state": "pending", "why": "backoff"}

        waiting = [h["pid"] for h in hosts.live_hubs(exclude_self=True) if str(h["pid"]) not in (msg.get("passes") or {})]
        if waiting:
            return {"state": "pending", "why": "waiting_hub", "hubs": waiting}
        if running is not None:
            # A legacy backend is running this conversation and did not receive it from inside (no plugin, or
            # the injection failed): delivering through the gateway now would create a second, parallel turn.
            return self._wait(msg_id, "hub_turn_running", pid=running.get("pid"))

        claimed = outbox.claim(msg_id, self.pid)
        if claimed is None:
            return {"state": "pending", "why": "busy"}
        order = [k for k in [claimed.get("to_gateway_key"), *keys] if k]
        order = list(dict.fromkeys(order))
        last: BridgeError | None = None
        for key in order:
            try:
                receipt = run_sync(self.gw.submit(key, text, input_id=claimed["id"]), timeout=45)
            except BridgeError as exc:
                last = exc
                if exc.code == "session_not_found":
                    continue  # another id of the same conversation may be the one the gateway knows
                break
            except Exception as exc:  # noqa: BLE001 - any transport failure becomes "try again"
                last = BridgeError("gateway_unavailable", f"Failed to talk to the gateway ({type(exc).__name__}: {str(exc)[:120]}).")
                break
            done = outbox.finish(claimed, "sent", "delivered", pid=self.pid,
                                 delivered={"ts": self.clock(), "path": "gateway", "by": self.pid, "key": key,
                                            "admission_id": (receipt or {}).get("admission_id")})
            self._log(done, "delivered", path="gateway")
            return self._view(done)
        assert last is not None
        if last.code in TRANSIENT:
            tries = sum(1 for a in claimed.get("attempts", []) if a.get("path") == "gateway") + 1
            claimed["next_try"] = self.clock() + min(60.0, 2.0 ** min(tries, 6))
            claimed["last_error"] = {"code": last.code, "message": last.message}
            outbox.release(claimed, attempt={"by": self.pid, "path": "gateway", "result": last.code}, pid=self.pid)
            return {"state": "pending", "why": last.code, "message": last.message}
        done = outbox.finish(claimed, "dead", "failed", pid=self.pid, error={"code": last.code, "message": last.message})
        self._log(done, f"failed:{last.code}")
        return self._view(done)

    # ── retries until a deadline (fast path for whoever just sent) ───────────
    def deliver(self, msg_id: str, wait_s: float = 8.0) -> dict:
        deadline = self.clock() + wait_s
        res = self.try_deliver(msg_id, force=True)
        while res.get("state") == "pending" and res.get("why") in ("waiting_hub", "busy") and self.clock() < deadline:
            self.sleep(0.25)
            res = self.try_deliver(msg_id, force=True)
        return res

    def pump(self) -> list[dict]:
        """One worker pass: try everything pending. Return what changed state."""
        changed = []
        for msg in outbox.queued("pending"):
            try:
                res = self.try_deliver(msg["id"])
            except Exception as exc:  # noqa: BLE001 - one bad message does not stop the queue
                res = {"state": "pending", "why": f"internal error: {type(exc).__name__}: {str(exc)[:160]}"}
            if res.get("state") in ("delivered", "failed"):
                changed.append({"id": msg["id"], **res})
        return changed

    # ── helpers ──────────────────────────────────────────────────────────────
    def _may_hold(self, msg: dict, keys: list[str], running: dict | None) -> bool:
        """Is it worth asking THIS Hub? Always the first time; afterwards only with a sign that it holds the
        conversation (each question that misses writes a warning to the Hermes log)."""
        if str(self.pid) not in (msg.get("passes") or {}):
            return True
        if running is not None and running.get("pid") == self.pid:
            return True
        leases = hosts.read_leases()
        return any((leases.get(k) or {}).get("pid") == self.pid for k in keys)

    def _inject(self, keys: list[str], text: str) -> str | None:
        inject = self.inject
        for key in keys if inject is not None else ():
            try:
                if inject(key, text):
                    return key
            except Exception:  # noqa: BLE001 - a failing injection counts as "not here"
                continue
        return None

    def _wait(self, msg_id: str, why: str, **extra) -> dict:
        outbox.update_queued(msg_id, next_try=self.clock() + 3.0, last_error={"code": why, "message": WHY.get(why, why)})
        return {"state": "pending", "why": why, **extra}

    @staticmethod
    def _view(msg: dict) -> dict:
        out = {"state": msg.get("state"), "id": msg.get("id")}
        if msg.get("delivered"):
            out["path"] = msg["delivered"].get("path")
        if msg.get("error"):
            out["why"], out["message"] = msg["error"].get("code"), msg["error"].get("message")
        return out

    def _log(self, msg: dict, status: str, **extra) -> None:
        core.append_ledger({"ts": self.clock(), "id": msg["id"], "kind": msg.get("kind"), "from": msg.get("from"),
                            "from_title": msg.get("from_title"), "to": msg.get("to"), "to_title": msg.get("to_title"),
                            "hop": msg.get("hop"), "status": status, **extra})
