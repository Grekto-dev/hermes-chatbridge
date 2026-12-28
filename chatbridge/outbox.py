"""chatbridge's durable outbox: one JSON file per message, states by directory.

Why it exists: delivery may not be possible right now (the user's click is missing, the gateway is
restarting, the destination chat is held by a backend) and three processes touch the same messages
(gateway, Hub and CLI). Every state change is an atomic ``rename``, so two processes never deliver the
same message and nothing is lost if one of them dies halfway.

Directories (under ``~/.hermes/chatbridge/outbox/``):

- ``queue/``    waiting: ``awaiting_auth`` (the user still has to authorize) or ``pending`` (still to deliver)
- ``claimed/``  being delivered by a process (``<id>.<pid>.json``)
- ``sent/``     delivered; keeps the life cycle (turn started, replied) for the automatic reply
- ``dead/``     closed without delivery: ``denied``, ``expired``, ``failed``
"""
from __future__ import annotations

import contextlib
import json
import os
import time
from pathlib import Path

from . import core

BUCKETS = ("queue", "claimed", "sent", "dead")
AUTH_TTL_S = 24 * 3600        # unanswered authorization request
DELIVERY_TTL_S = 24 * 3600    # authorized message that could not be delivered
KEEP_S = 7 * 24 * 3600        # history in sent/ and dead/


def root() -> Path:
    return core.state_dir() / "outbox"


def _dir(bucket: str) -> Path:
    return core.ensure_dir(root() / bucket)


def _read(path: Path) -> dict | None:
    try:
        data = json.loads(path.read_text("utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) and data.get("id") else None


def _pid_alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
    except (ProcessLookupError, TypeError, ValueError):
        return False
    except PermissionError:
        return True
    return int(pid) > 0


def new(*, kind: str, src: str, src_title: str, dst: str, dst_title: str, text: str, hop: int = 1,
        state: str = "pending", want_reply: bool = True, in_reply_to: str | None = None,
        dst_keys: list[str] | None = None, extra: dict | None = None) -> dict:
    """Create and save a message in ``queue/``. ``dst_keys``: destination session ids (tip and root)."""
    now = time.time()
    msg = {
        "id": core.new_message_id(), "kind": kind, "created": now, "updated": now,
        "from": src, "from_title": src_title, "to": dst, "to_title": dst_title,
        "to_keys": list(dict.fromkeys([k for k in (dst_keys or [dst]) if k])),
        "text": text, "hop": int(hop), "want_reply": bool(want_reply) and kind == "message",
        "in_reply_to": in_reply_to, "state": state, "attempts": [], "passes": {},
    }
    if extra:
        msg.update(extra)
    core.write_json_atomic(_dir("queue") / f"{msg['id']}.json", msg, indent=1)
    return msg


def get(msg_id: str) -> dict | None:
    """Most definitive record of the message (sent > dead > claimed > queue)."""
    for bucket in ("sent", "dead"):
        if (msg := _read(_dir(bucket) / f"{msg_id}.json")):
            return msg
    for path in _dir("claimed").glob(f"{msg_id}.*.json"):
        if (msg := _read(path)):
            return msg
    return _read(_dir("queue") / f"{msg_id}.json")


def _locate(msg_id: str) -> Path | None:
    for bucket in ("sent", "dead"):
        path = _dir(bucket) / f"{msg_id}.json"
        if path.exists():
            return path
    for path in _dir("claimed").glob(f"{msg_id}.*.json"):
        return path
    path = _dir("queue") / f"{msg_id}.json"
    return path if path.exists() else None


# Annotations that hooks in ANOTHER process may make while the message is still being delivered (the
# destination's turn can start before the deliverer saves the final state): the deliverer never overwrites them.
LIFECYCLE = ("turn_started", "turn_ended", "replied", "nudged", "reply_id")


def _keep_lifecycle(msg: dict, on_disk: dict | None) -> None:
    for key in LIFECYCLE:
        if on_disk and on_disk.get(key) and not msg.get(key):
            msg[key] = on_disk[key]


def listing(bucket: str) -> list[dict]:
    out = [m for p in sorted(_dir(bucket).glob("*.json")) if (m := _read(p))]
    out.sort(key=lambda m: m.get("created", 0))
    return out


def queued(state: str | None = None) -> list[dict]:
    return [m for m in listing("queue") if state is None or m.get("state") == state]


def update_queued(msg_id: str, **changes) -> dict | None:
    """Change fields of a message that is in ``queue/`` (under lock); None if it has already left."""
    with core.locked("outbox"):
        path = _dir("queue") / f"{msg_id}.json"
        msg = _read(path)
        if msg is None:
            return None
        msg.update(changes, updated=time.time())
        core.write_json_atomic(path, msg, indent=1)
        return msg


def note_pass(msg_id: str, pid: int) -> None:
    """A Hub backend declares it does NOT have the destination loaded (frees the gateway delivery path)."""
    with core.locked("outbox"):
        path = _dir("queue") / f"{msg_id}.json"
        msg = _read(path)
        if msg is not None:
            msg.setdefault("passes", {})[str(pid)] = time.time()
            core.write_json_atomic(path, msg, indent=1)


def claim(msg_id: str, pid: int | None = None) -> dict | None:
    """Take the message for delivery (atomic rename). None if another process already took it."""
    pid = pid or os.getpid()
    src, dst = _dir("queue") / f"{msg_id}.json", _dir("claimed") / f"{msg_id}.{pid}.json"
    with core.locked("outbox"):
        try:
            os.rename(src, dst)
        except OSError:
            return None
        msg = _read(dst)
        if msg is None or msg.get("state") != "pending":  # unreadable or not yet authorized: give it back
            with contextlib.suppress(OSError):
                os.rename(dst, src)
            return None
        return msg


def _claimed_path(msg_id: str, pid: int | None = None) -> Path:
    return _dir("claimed") / f"{msg_id}.{pid or os.getpid()}.json"


def release(msg: dict, *, attempt: dict | None = None, pid: int | None = None) -> None:
    """Return to the queue a claimed message that could not be delivered now."""
    with core.locked("outbox"):
        _release(msg, attempt=attempt, pid=pid)


def _release(msg: dict, *, attempt: dict | None = None, pid: int | None = None) -> None:
    _keep_lifecycle(msg, _read(_claimed_path(msg["id"], pid)))
    if attempt:
        msg.setdefault("attempts", []).append({"ts": time.time(), **attempt})
        msg["attempts"] = msg["attempts"][-12:]
    msg["updated"] = time.time()
    core.write_json_atomic(_dir("queue") / f"{msg['id']}.json", msg, indent=1)
    with contextlib.suppress(OSError):
        _claimed_path(msg["id"], pid).unlink()


def finish(msg: dict, bucket: str, state: str, *, pid: int | None = None, **fields) -> dict:
    """Move a claimed (or still queued) message to ``sent/`` or ``dead/`` with its final state."""
    with core.locked("outbox"):
        return _finish(msg, bucket, state, pid=pid, **fields)


def _finish(msg: dict, bucket: str, state: str, *, pid: int | None = None, **fields) -> dict:
    _keep_lifecycle(msg, _read(_claimed_path(msg["id"], pid)))
    if state == "delivered" and (msg.get("replied") or {}).get("outcome") == "answered":
        state = "answered"  # the destination replied before the deliverer saved the final state
    msg.update(fields, state=state, updated=time.time())
    core.write_json_atomic(_dir(bucket) / f"{msg['id']}.json", msg, indent=1)
    for stale in (_claimed_path(msg["id"], pid), _dir("queue") / f"{msg['id']}.json"):
        with contextlib.suppress(OSError):
            stale.unlink()
    return msg


def update_sent(msg_id: str, **changes) -> dict | None:
    """Annotate a message's life cycle (turn started, answered…), wherever it is."""
    with core.locked("outbox"):
        path = _locate(msg_id)
        msg = _read(path) if path else None
        if msg is None or path is None:
            return None
        if path.parent.name != "sent":
            changes.pop("state", None)  # still being delivered: the deliverer sets the final state (see _finish)
        msg.update(changes, updated=time.time())
        core.write_json_atomic(path, msg, indent=1)
        return msg


def mark_once(msg_id: str, field: str, value) -> dict | None:
    """Set ``field`` only if it is not set yet; return the record only to WHOEVER set it
    (prevents two processes from replying or notifying twice)."""
    with core.locked("outbox"):
        path = _locate(msg_id)
        msg = _read(path) if path else None
        if msg is None or path is None or msg.get(field):
            return None
        msg.update({field: value, "updated": time.time()})
        core.write_json_atomic(path, msg, indent=1)
        return msg


def recover(now: float | None = None) -> list[tuple[str, str]]:
    """Repair what a dead process left half done; return [(id, what was done)].

    - claimed by a dead process and already saved in sent/dead: delete the leftover;
    - claimed by a dead process, no final destination: back to the queue (gateway delivery is idempotent by
      message id; an injection into the Hub vanishes with the process, so resending does not duplicate);
    - delivered by injection into a Hub that died BEFORE the turn started: that process's queue was
      memory only, so the message was lost: back to the queue.
    """
    now = time.time() if now is None else now
    done: list[tuple[str, str]] = []
    with core.locked("outbox"):
        for path in sorted(_dir("claimed").glob("*.json")):
            parts = path.name.rsplit(".", 2)
            if len(parts) != 3 or _pid_alive(parts[1]):
                continue
            msg = _read(path)
            mid = parts[0]
            final = any((_dir(b) / f"{mid}.json").exists() for b in ("sent", "dead"))
            if msg is not None and not final:
                msg.setdefault("attempts", []).append({"ts": now, "result": "claimer_died", "by": int(parts[1])})
                msg["updated"] = now
                core.write_json_atomic(_dir("queue") / f"{mid}.json", msg, indent=1)
                done.append((mid, "requeued:claimer_died"))
            with contextlib.suppress(OSError):
                path.unlink()
        for path in sorted(_dir("sent").glob("*.json")):
            msg = _read(path)
            if msg is None or msg.get("state") != "delivered" or msg.get("turn_started"):
                continue
            via = msg.get("delivered") or {}
            if via.get("path") == "hub" and not _pid_alive(via.get("by")):
                msg.setdefault("attempts", []).append({"ts": now, "result": "hub_died_before_turn", "by": via.get("by")})
                msg.update(state="pending", delivered=None, passes={}, updated=now)
                core.write_json_atomic(_dir("queue") / f"{msg['id']}.json", msg, indent=1)
                with contextlib.suppress(OSError):
                    path.unlink()
                done.append((msg["id"], "requeued:hub_died_before_turn"))
    return done


def expire(now: float | None = None) -> list[dict]:
    """Expire what has waited too long and delete old history; return the messages expired now."""
    now = time.time() if now is None else now
    expired = []
    with core.locked("outbox"):
        for msg in listing("queue"):
            ttl = AUTH_TTL_S if msg.get("state") == "awaiting_auth" else DELIVERY_TTL_S
            if now - float(msg.get("created", now)) > ttl:
                was = msg.get("state")
                expired.append(_finish(msg, "dead", "expired", expired_from=was))
        for bucket in ("sent", "dead"):
            for path in _dir(bucket).glob("*.json"):
                with contextlib.suppress(OSError):
                    if now - path.stat().st_mtime > KEEP_S:
                        path.unlink()
    return expired
