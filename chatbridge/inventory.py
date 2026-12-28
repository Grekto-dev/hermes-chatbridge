"""Conversation inventory: joins what the gateway holds in memory with what is persisted.

Why it exists: the gateway's ``session.list`` has two feeds. ``scope=live`` lists only the sessions loaded
in the gateway's memory; ``scope=stored`` lists only the ENDED ones (``ended_at`` set) or the
closed-and-idle ones. A conversation running in the Hub backend (``hermes serve``) is not in the gateway's
memory and, with a NULL ``ended_at``, shows up in NEITHER feed, although ``session.resume`` restores it fine.

Solution: inventory = live ∪ stored ∪ ``state.db`` read in read-only mode (a few metadata columns; never
prompts, messages, tokens or credentials). If the gateway or ``state.db`` cannot be read, the inventory
degrades to whatever is available and returns an explicit warning (it never fails silently).
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import NamedTuple
from urllib.parse import quote

from . import core

# Conversation source labels (gateway/session_listing.py::_LOCAL_SOURCES, without 'cron').
CHAT_SOURCES = ("local", "desktop", "gui", "cli", "tui")


class Inventory(NamedTuple):
    rows: list
    warnings: list


class InventoryError(Exception):
    pass


def is_legacy_id(session_id: str) -> bool:
    """A chat created before the gateway owned sessions (id ``YYYYMMDD_HHMMSS_xxxxxx``, not ``local-…``).
    The gateway only opens it after ADOPTING it (``gateway/session_local_migration.py::adopt_legacy_session``)."""
    return not str(session_id or "").startswith("local-")


def read_leases(path: Path | None = None) -> dict[str, dict]:
    """Live execution leases ({session_id: {pid, surface}}); see ``chatbridge.hosts.read_leases``."""
    from . import hosts
    return hosts.read_leases(path)


def state_db_path() -> Path:
    explicit = os.environ.get("CHATBRIDGE_STATE_DB")
    if explicit:
        return Path(explicit)
    return Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes") / "state.db"


def read_state_db(path: Path | None = None) -> list[dict]:
    """Persisted conversations (lineage root, visible, with messages). Read-only."""
    p = Path(path) if path else state_db_path()
    if not p.exists():
        raise InventoryError(f"state.db not found at {p}")
    marks = ",".join("?" * len(CHAT_SOURCES))
    conn = None
    try:
        conn = sqlite3.connect(f"file:{quote(str(p))}?mode=ro", uri=True, timeout=3)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        found = conn.execute(
            "SELECT id, title, source, started_at, ended_at, end_reason, message_count, model, last_activity_at "
            "FROM sessions WHERE parent_session_id IS NULL AND COALESCE(hidden,0)=0 AND COALESCE(archived,0)=0 "
            f"AND COALESCE(message_count,0)>0 AND source IN ({marks})", CHAT_SOURCES).fetchall()
    except sqlite3.Error as exc:
        raise InventoryError(f"state.db unreadable ({exc})") from exc
    finally:
        if conn is not None:
            conn.close()
    rows = [dict(r) for r in found]
    try:
        _attach_lineage(p, rows)
    except sqlite3.Error:
        pass  # without lineage the keys are just the root id; delivery through the gateway does not depend on it
    return rows


def _connect_ro(p: Path):
    conn = sqlite3.connect(f"file:{quote(str(p))}?mode=ro", uri=True, timeout=3)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _attach_lineage(p: Path, rows: list[dict]) -> None:
    """Record on each root the ids of the descendants that are the SAME conversation (compaction with id
    rotation), never subagents: a Hub backend knows the in-memory conversation by these ids."""
    conn = _connect_ro(p)
    try:
        kids = conn.execute("SELECT id, parent_session_id FROM sessions WHERE parent_session_id IS NOT NULL "
                            "AND source != 'subagent' ORDER BY started_at").fetchall()
    finally:
        conn.close()
    children: dict[str, list[str]] = {}
    for k in kids:
        children.setdefault(k["parent_session_id"], []).append(k["id"])
    for row in rows:
        chain, todo = [], [row["id"]]
        while todo and len(chain) < 64:
            for kid in children.get(todo.pop(), []):
                chain.append(kid)
                todo.append(kid)
        row["lineage"] = chain


def lookup_session(session_id: str, path: Path | None = None) -> dict | None:
    """Metadata for ONE session by exact id, even if brand new (no messages) or a child. Read-only."""
    p = Path(path) if path else state_db_path()
    if not session_id or not p.exists():
        return None
    try:
        conn = _connect_ro(p)
        try:
            row = conn.execute("SELECT id, title, source, parent_session_id, started_at, ended_at, message_count "
                               "FROM sessions WHERE id = ?", (session_id,)).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None
    return dict(row) if row else None


def _norm(row: dict, origin: str) -> dict:
    sid = core.row_id(row)
    ended = origin != "live" and (row.get("ended_at") is not None or origin == "stored")
    return {
        "id": sid, "session_id": sid, "title": row.get("title") or "", "source": row.get("source"),
        "started_at": row.get("started_at"), "message_count": row.get("message_count", 0), "model": row.get("model"),
        "running": bool(row.get("running")), "loaded": origin == "live", "ended": ended,
        "last_active": row.get("last_activity_at") or row.get("started_at") or 0,
        "_lineage_root_id": row.get("_lineage_root_id") or row.get("lineage_root_id"), "origins": [origin],
        "lineage": list(row.get("lineage") or []),
    }


def session_keys(row: dict) -> list[str]:
    """Every id a backend may know this conversation by: current tip, root and lineage."""
    return list(dict.fromkeys(k for k in [core.row_id(row), core.canon(row), *(row.get("lineage") or [])] if k))


def known_ids(rows: list[dict]) -> set[str]:
    """All ids (current, root and lineage) of the conversations in the inventory."""
    return {key for row in rows for key in session_keys(row)}


def merge(live: list[dict], stored: list[dict], persisted: list[dict], leases: dict | None = None,
          turns: dict | None = None, hub_pids: set | None = None) -> list[dict]:
    """Join the three sources by canonical id. Field priority: live > stored > state.db.

    ``leases`` ({session_id: {pid, surface}}) records who holds each conversation and predicts whether the
    gateway can open it: a LEGACY-id chat with a live lease cannot be adopted (see ``is_legacy_id``).
    ``turns``: turns in progress in legacy backends. ``hub_pids``: Hub backends with the chatbridge plugin
    alive; a conversation held by one of them receives the message from inside it (``via: hub``).
    """
    leases, turns, hub_pids = leases or {}, turns or {}, hub_pids or set()
    out: dict[str, dict] = {}
    for origin, rows in (("live", live), ("stored", stored), ("db", persisted)):
        for raw in rows:
            row = _norm(raw, origin)
            key = core.canon(row)
            cur = out.get(key)
            if cur is None:
                out[key] = row
                continue
            cur["origins"].append(origin)
            for field in ("title", "source", "started_at", "model"):
                if not cur.get(field) and row.get(field):
                    cur[field] = row[field]
            cur["message_count"] = max(cur.get("message_count") or 0, row.get("message_count") or 0)
            cur["last_active"] = max(cur.get("last_active") or 0, row.get("last_active") or 0)
            cur["running"] = cur["running"] or row["running"]
            cur["loaded"] = cur["loaded"] or row["loaded"]
            cur["ended"] = cur["ended"] or row["ended"]  # state_of() gives loaded/running precedence
            cur["lineage"] = list(dict.fromkeys([*cur.get("lineage", []), *row.get("lineage", []),
                                                 *([row["id"]] if row["id"] != cur["id"] else [])]))
    rows = list(out.values())
    for r in rows:
        r["state"] = state_of(r)
        keys = session_keys(r)
        lease = next((leases[k] for k in keys if k in leases), None)
        r["lease"] = lease
        # Turn in progress in a legacy (Hub) backend: the gateway cannot see it, but the on-disk marker can.
        r["hub_turn"] = next((turns[k] for k in keys if k in turns), None)
        if r["hub_turn"]:
            r["running"] = True
            r["state"] = "running"
        holder = (r["hub_turn"] or lease or {}).get("pid")
        # With the plugin loaded in the backend that holds the conversation, delivery happens INSIDE it.
        r["via"] = "hub" if holder is not None and holder in hub_pids else "gateway"
        legacy_held = bool(lease) and is_legacy_id(core.row_id(r))
        r["deliverable"] = not legacy_held or r["via"] == "hub"
        r["blocked_reason"] = None if r["deliverable"] else "legacy_open_in_desktop"
        if not r["deliverable"]:
            r["state"] = "held"  # the 'stored' feed also lists open legacy chats; 'ended' would mislead
    rows.sort(key=lambda r: r.get("last_active") or 0, reverse=True)
    return rows


def state_of(row: dict) -> str:
    """running (turn in progress) | loaded (in gateway memory) | ended |
    offline (persisted, not in gateway memory; the gateway restores it when the message arrives).
    ``held`` (legacy id held by a backend WITHOUT the plugin: cannot receive now) is assigned in ``merge``."""
    if row.get("running"):
        return "running"
    if row.get("loaded"):
        return "loaded"
    if row.get("ended"):
        return "ended"
    return "offline"


def partial_hint(warnings: list[str]) -> str:
    return (" WARNING: partial inventory (" + "; ".join(warnings) + ").") if warnings else ""
