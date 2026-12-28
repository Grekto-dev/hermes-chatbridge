"""Test support: everything isolated in temporary directories (nothing from the real ~/.hermes is read or written)."""
import json
import logging
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from chatbridge import core, hosts
from chatbridge.core import BridgeError
from chatbridge.inventory import Inventory
from chatbridge.router import Router
from chatbridge.service import Bridge

logging.getLogger("chatbridge").setLevel(logging.CRITICAL)  # the tests cause failures on purpose

LEAD, OPS = "local-lead00000000", "local-ops000000000"
LEGACY, OTHER = "20260101_000000_abc123", "local-other0000000"


def row(sid, title, state="loaded", **extra):
    base = {"id": sid, "session_id": sid, "title": title, "state": state, "running": state == "running",
            "origins": ["live"], "lineage": [], "deliverable": True, "via": "gateway"}
    base.update(extra)
    return base


def rows():
    return [row(LEAD, "Project coordinator"), row(OPS, "Build agent", "offline", origins=["db"]),
            row(LEGACY, "Docs agent", "ended", origins=["stored", "db"]),
            row(OTHER, "Research notes", "running")]


class FakeGW:
    """Fake gateway: records what would be sent; ``fail`` is a queue of errors to raise."""

    def __init__(self, inventory_rows=None, warnings=None):
        self.rows = rows() if inventory_rows is None else inventory_rows
        self.warnings, self.sent, self.fail, self.created = warnings or [], [], [], []
        self.unknown: set[str] = set()
        self.create_count = 0

    async def inventory(self):
        return Inventory(self.rows, list(self.warnings))

    async def ping(self):
        return True

    async def submit(self, session_id, text, input_id=None):
        if session_id in self.unknown:
            raise BridgeError("session_not_found", "unknown to me")
        if self.fail:
            raise self.fail.pop(0)
        self.sent.append({"session_id": session_id, "text": text, "input_id": input_id})
        return {"admission_id": f"adm-{len(self.sent)}", "status": "queued"}

    async def create(self, title, **options):
        self.created.append({"title": title, **options})
        return {"session_id": f"local-new{len(self.created):09d}", "message_count": self.create_count}


class Asker:
    """Fake choice card: answers with ``answer`` (a label), or simulates an absent user."""

    def __init__(self, answer=None, outcome=None):
        self.answer, self.asked = answer, []
        self.outcome = outcome or ("submitted" if answer is not None else "timed_out")

    def __call__(self, questions):
        self.asked.append(questions)
        return {"answers": {"q0": self.answer} if self.answer is not None else {}, "outcome": self.outcome}


class Clock:
    """Fake clock that starts at the real time (outbox files use the real time)."""

    def __init__(self, now=None):
        self.now = __import__("time").time() if now is None else now

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class Base(unittest.TestCase):
    """Isolates bridge state, leases, turn markers and state.db in temporary folders."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._cleanup_tmp)
        self.dir = Path(self.tmp.name)
        self._env = {k: os.environ.get(k) for k in ("CHATBRIDGE_HOME", "CHATBRIDGE_LEASES", "CHATBRIDGE_TURN_MARKERS",
                                                     "CHATBRIDGE_STATE_DB", "HERMES_SESSION_ID", "HERMES_HOME")}
        os.environ["CHATBRIDGE_HOME"] = str(self.dir / "bridge")
        os.environ["CHATBRIDGE_LEASES"] = str(self.dir / "active_sessions.json")
        os.environ["CHATBRIDGE_TURN_MARKERS"] = str(self.dir / "interrupted_turns.json")
        os.environ["CHATBRIDGE_STATE_DB"] = str(self.dir / "state.db")
        os.environ["HERMES_HOME"] = str(self.dir / "hermes")   # no test talks to the real gateway
        os.environ.pop("HERMES_SESSION_ID", None)
        self.addCleanup(self._restore)
        self.clock = Clock()
        self.gw = FakeGW()
        self.procs = []
        self.addCleanup(self._reap)

    def _cleanup_tmp(self):
        import time
        for attempt in range(6):
            try:
                self.tmp.cleanup()
                return
            except OSError:
                if os.name != "nt" or attempt == 5:
                    raise
                time.sleep(0.05 * (attempt + 1))

    def _reap(self):
        for proc in self.procs:
            proc.kill()
            proc.wait()

    def _restore(self):
        for key, value in self._env.items():
            os.environ.pop(key, None) if value is None else os.environ.__setitem__(key, value)

    # ── setup ────────────────────────────────────────────────────────────────
    def bridge(self, role="gateway", inject=None):
        router = Router(self.gw, role=role, inject=inject, clock=self.clock, sleep=self.clock.sleep)
        return Bridge(self.gw, router, clock=self.clock)

    def allow(self, *pairs):
        with core.edit_policy() as policy:
            for src, dst in pairs:
                core.add_link(policy, src, dst)

    def other_process(self) -> int:
        """A live process that is not this one (plays the part of another backend)."""
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
        self.procs.append(proc)
        return proc.pid

    def announce_hub(self, pid: int, **info):
        core.write_json_atomic(hosts.hosts_dir() / f"{pid}.json",
                               {"pid": pid, "role": "hub", "start": hosts.proc_start(pid), "ts": __import__("time").time(), **info})

    def set_leases(self, entries):
        Path(os.environ["CHATBRIDGE_LEASES"]).write_text(json.dumps({"entries": entries}), "utf-8")

    def set_turns(self, turns):
        Path(os.environ["CHATBRIDGE_TURN_MARKERS"]).write_text(json.dumps(turns), "utf-8")

    def ledger(self):
        return [(e.get("status"), e.get("to_title") or e.get("to")) for e in core.read_ledger()]


def dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid
