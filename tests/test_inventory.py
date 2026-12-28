"""Conversation inventory and (read-only) reading of backend state.

Regressions covered:
- desktop chats invisible to chatbridge: ``session.list`` has two feeds and neither one lists a
  conversation running in the Hub backend; the inventory joins live + stored + state.db.
- the gateway refusing to open a chat: legacy id held by the Hub.
"""
import asyncio
import hashlib
import os
import sqlite3
import sys
import time
import types
import unittest
from pathlib import Path

from chatbridge import core, gateway, hosts, inventory
from chatbridge.core import BridgeError

from helpers import Base, dead_pid

LEAD = "local-" + "a" * 64
OPS = "local-" + "b" * 64
OTHER = "local-" + "c" * 64
LEGACY = "20260101_000000_abc123"

# Scenario: OTHER is in gateway memory (live); OPS is ended (stored);
# LEAD runs in the Hub with a NULL ended_at, so only state.db knows it.
LIVE = [{"id": OTHER, "session_id": OTHER, "title": "Research notes", "source": "local", "running": True,
         "started_at": 100.0, "message_count": 500}]
STORED = [{"id": OPS, "session_id": OPS, "title": "Build agent", "source": "local",
           "running": False, "started_at": 200.0, "message_count": 7}]
DB = [
    {"id": LEAD, "title": "Project coordinator", "source": "local", "started_at": 150.0, "ended_at": None, "end_reason": None,
     "message_count": 250, "model": "m", "last_activity_at": 900.0},
    {"id": OPS, "title": "Build agent", "source": "local", "started_at": 200.0, "ended_at": 5.0,
     "end_reason": "startup_orphan_reap", "message_count": 7, "model": "m", "last_activity_at": 300.0},
    {"id": LEGACY, "title": "Docs agent", "source": "desktop", "started_at": 250.0, "ended_at": None,
     "end_reason": None, "message_count": 9, "model": "m", "last_activity_at": 260.0},
]


def by_id(rows):
    return {core.row_id(r): r for r in rows}


class MergeTests(unittest.TestCase):
    def test_persisted_session_outside_both_feeds_is_listed(self):
        rows = by_id(inventory.merge(LIVE, STORED, DB))
        self.assertEqual(set(rows), {LEAD, OPS, OTHER, LEGACY})
        self.assertEqual((rows[LEAD]["state"], rows[LEAD]["origins"]), ("offline", ["db"]))
        self.assertEqual((rows[OPS]["state"], rows[OTHER]["state"]), ("ended", "running"))

    def test_loaded_wins_over_stale_db_ended(self):
        live = [{"id": OPS, "title": "t", "source": "local", "running": False}]
        self.assertEqual(by_id(inventory.merge(live, [], DB))[OPS]["state"], "loaded")

    def test_sorted_by_last_activity(self):
        self.assertEqual(core.row_id(inventory.merge(LIVE, STORED, DB)[0]), LEAD)

    def test_lineage_root_dedup_between_live_tip_and_db_root(self):
        live = [{"id": "local-tip", "title": "x", "_lineage_root_id": "local-root", "running": False}]
        db = [{"id": "local-root", "title": "x", "source": "local", "ended_at": None, "message_count": 3, "lineage": ["local-mid", "local-tip"]}]
        rows = inventory.merge(live, [], db)
        self.assertEqual(len(rows), 1)
        self.assertEqual(core.row_id(rows[0]), "local-tip", "sends to the current id")
        self.assertEqual(core.canon(rows[0]), "local-root", "authorizes by the root id")
        self.assertEqual(inventory.session_keys(rows[0]), ["local-tip", "local-root", "local-mid"])

    def test_legacy_chat_held_by_a_backend_without_the_plugin_is_held(self):
        rows = by_id(inventory.merge([], [], DB, leases={LEGACY: {"pid": 4242, "surface": "desktop"}}))
        self.assertEqual((rows[LEGACY]["state"], rows[LEGACY]["deliverable"], rows[LEGACY]["via"]), ("held", False, "gateway"))
        self.assertEqual(rows[LEGACY]["blocked_reason"], "legacy_open_in_desktop")

    def test_same_chat_is_deliverable_through_a_hub_that_has_the_plugin(self):
        rows = by_id(inventory.merge([], [], DB, leases={LEGACY: {"pid": 4242, "surface": "desktop"}}, hub_pids={4242}))
        self.assertEqual((rows[LEGACY]["deliverable"], rows[LEGACY]["via"], rows[LEGACY]["state"]), (True, "hub", "offline"))

    def test_canonical_chat_with_lease_and_legacy_without_lease_stay_deliverable(self):
        rows = by_id(inventory.merge([], [], DB, leases={LEAD: {"pid": 4242, "surface": "desktop"}}))
        self.assertTrue(rows[LEAD]["deliverable"] and rows[LEGACY]["deliverable"])
        self.assertEqual(rows[LEAD]["lease"]["pid"], 4242)

    def test_turn_running_in_the_hub_shows_as_running(self):
        # The gateway cannot see Hub turns; the on-disk marker can.
        rows = by_id(inventory.merge([], [], DB, turns={LEAD: {"pid": 4242, "started_at": 1.0}}, hub_pids={4242}))
        self.assertEqual((rows[LEAD]["state"], rows[LEAD]["running"], rows[LEAD]["via"]), ("running", True, "hub"))
        self.assertIsNone(rows[OPS]["hub_turn"])

    def test_lease_found_by_any_id_of_the_conversation(self):
        db = [{"id": "20260101_000000_aaaaaa", "title": "x", "source": "desktop", "message_count": 3, "lineage": ["20260102_000000_bbbbbb"]}]
        rows = inventory.merge([], [], db, leases={"20260102_000000_bbbbbb": {"pid": 7, "surface": "desktop"}})
        self.assertEqual((rows[0]["lease"]["pid"], rows[0]["deliverable"]), (7, False))

    def test_legacy_id_detection(self):
        self.assertTrue(inventory.is_legacy_id(LEGACY))
        self.assertFalse(inventory.is_legacy_id(LEAD))


def make_db(path: Path):
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, title TEXT, source TEXT, started_at REAL, ended_at REAL, "
              "end_reason TEXT, message_count INTEGER, model TEXT, last_activity_at REAL, parent_session_id TEXT, "
              "hidden INTEGER DEFAULT 0, archived INTEGER DEFAULT 0, system_prompt TEXT)")
    rows = [
        ("local-ok", "Regular chat", "local", 1, None, None, 5, "m", 9, None, 0, 0, "SECRET-DO-NOT-READ"),
        ("local-ended", "Ended", "desktop", 1, 2, "x", 5, "m", 8, None, 0, 0, None),
        ("local-hidden", "Hidden", "local", 1, None, None, 5, "m", 7, None, 1, 0, None),
        ("local-arch", "Archived", "local", 1, None, None, 5, "m", 7, None, 0, 1, None),
        ("sub-1", "Subagent: x", "subagent", 1, None, None, 5, "m", 7, "local-ok", 0, 0, None),
        ("local-child", "Child", "local", 2, None, None, 5, "m", 7, "local-ok", 0, 0, None),
        ("local-grandchild", "Grandchild", "local", 3, None, None, 5, "m", 7, "local-child", 0, 0, None),
        ("cron-1", "cron", "cron", 1, None, None, 5, "m", 7, None, 0, 0, None),
        ("local-empty", "No messages", "local", 1, None, None, 0, "m", 7, None, 0, 0, None),
    ]
    c.executemany("INSERT INTO sessions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()


class StateDbTests(unittest.TestCase):
    def setUp(self):
        self.tmp = __import__("tempfile").TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "state.db"
        make_db(self.db)

    def test_reads_only_visible_top_level_chats(self):
        self.assertEqual({r["id"] for r in inventory.read_state_db(self.db)}, {"local-ok", "local-ended"})

    def test_lineage_lists_same_conversation_descendants_but_never_subagents(self):
        rows = by_id(inventory.read_state_db(self.db))
        self.assertEqual(rows["local-ok"]["lineage"], ["local-child", "local-grandchild"])
        self.assertEqual(rows["local-ended"]["lineage"], [])

    def test_never_returns_prompt_or_message_columns(self):
        for r in inventory.read_state_db(self.db):
            self.assertNotIn("system_prompt", r)
            self.assertNotIn("SECRET-DO-NOT-READ", str(r))
        self.assertNotIn("SECRET-DO-NOT-READ", str(inventory.lookup_session("local-ok", self.db)))

    def test_lookup_finds_brand_new_and_child_sessions(self):
        self.assertEqual((inventory.lookup_session("local-empty", self.db) or {})["message_count"], 0)
        self.assertEqual((inventory.lookup_session("sub-1", self.db) or {})["parent_session_id"], "local-ok")
        self.assertIsNone(inventory.lookup_session("missing", self.db))
        self.assertIsNone(inventory.lookup_session("local-ok", Path(self.tmp.name) / "no.db"))

    def test_read_only_does_not_touch_the_file(self):
        before = hashlib.sha256(self.db.read_bytes()).hexdigest()
        inventory.read_state_db(self.db)
        inventory.lookup_session("local-ok", self.db)
        self.assertEqual(before, hashlib.sha256(self.db.read_bytes()).hexdigest())
        conn = inventory._connect_ro(self.db)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("INSERT INTO sessions (id) VALUES ('x')")
        finally:
            conn.close()

    def test_missing_and_corrupt_db_raise_inventory_error(self):
        with self.assertRaises(inventory.InventoryError):
            inventory.read_state_db(Path(self.tmp.name) / "missing.db")
        bad = Path(self.tmp.name) / "bad.db"
        bad.write_bytes(b"this is not sqlite" * 50)
        with self.assertRaises(inventory.InventoryError):
            inventory.read_state_db(bad)
        empty = Path(self.tmp.name) / "empty.db"
        sqlite3.connect(empty).close()
        with self.assertRaises(inventory.InventoryError):
            inventory.read_state_db(empty)


class HostStateTests(Base):
    def test_leases_count_only_live_owners(self):
        self.set_leases([{"session_id": "a", "pid": os.getpid(), "surface": "desktop"},
                         {"session_id": "b", "pid": dead_pid(), "surface": "desktop"},
                         {"session_id": "", "pid": os.getpid()}, "junk", {"pid": os.getpid()}])
        self.assertEqual(hosts.read_leases(), {"a": {"pid": os.getpid(), "surface": "desktop"}})

    def test_running_turns_expose_only_pid_and_time(self):
        self.set_turns({"a": {"writer_pid": os.getpid(), "started_at": 5.0, "prompt": "PRIVATE TEXT", "attempts": 0},
                        "b": {"writer_pid": dead_pid(), "started_at": 6.0, "prompt": "x"},
                        "c": {"started_at": 7.0}, "d": "junk"})
        turns = hosts.read_running_turns()
        self.assertEqual(turns, {"a": {"pid": os.getpid(), "started_at": 5.0}})
        self.assertNotIn("PRIVATE TEXT", str(turns))
        self.assertEqual((hosts.running_in_legacy_backend(["x", "a"]) or {})["pid"], os.getpid())
        self.assertIsNone(hosts.running_in_legacy_backend(["x"]))

    def test_bad_or_missing_files_degrade_to_empty(self):
        self.assertEqual((hosts.read_leases(), hosts.read_running_turns()), ({}, {}))
        for junk in ("{not json", "[1,2]", '{"entries": "x"}'):
            Path(os.environ["CHATBRIDGE_LEASES"]).write_text(junk)
            Path(os.environ["CHATBRIDGE_TURN_MARKERS"]).write_text(junk)
            self.assertEqual((hosts.read_leases(), hosts.read_running_turns()), ({}, {}))

    def test_reading_never_modifies_the_registries(self):
        self.set_leases([{"session_id": "b", "pid": dead_pid(), "surface": "desktop"}])
        self.set_turns({"b": {"writer_pid": dead_pid(), "prompt": "x"}})
        files = [Path(os.environ[k]) for k in ("CHATBRIDGE_LEASES", "CHATBRIDGE_TURN_MARKERS")]
        before = [f.read_bytes() for f in files]
        hosts.read_leases(); hosts.read_running_turns()
        self.assertEqual(before, [f.read_bytes() for f in files], "pruning dead entries is Hermes's job, not ours")

    def test_role_detection(self):
        ctx = lambda tui, gw: types.SimpleNamespace(_manager=types.SimpleNamespace(  # noqa: E731
            has_tui_message_injector=tui, has_gateway_message_injector=gw))
        self.assertEqual(hosts.detect_role(ctx(True, False), ["-c", "x"]), "hub")
        self.assertEqual(hosts.detect_role(ctx(False, True), ["-c", "x"]), "gateway")
        self.assertEqual(hosts.detect_role(ctx(False, False), ["-c", "plugins", "enable", "chatbridge"]), "other")
        # If a Hermes update renames this internal detail, the command line decides.
        self.assertEqual(hosts.detect_role(object(), ["-c", "serve", "--host", "127.0.0.1", "--port", "9119"]), "hub")
        self.assertEqual(hosts.detect_role(object(), ["-c", "gateway", "run"]), "gateway")
        self.assertEqual(hosts.detect_role(object(), ["-c", "serve", "--status"]), "other")
        self.assertEqual(hosts.detect_role(None, ["-c", "chat"]), "other")

    def test_live_hosts_need_a_fresh_beat_from_the_same_process(self):
        hosts.beat("gateway", rev="abc")
        self.assertEqual([(h["pid"], h["role"], h["rev"]) for h in hosts.live_hosts()], [(os.getpid(), "gateway", "abc")])
        self.assertEqual(hosts.live_hubs(), [])
        other = self.other_process()
        self.announce_hub(other)
        self.assertEqual([h["pid"] for h in hosts.live_hubs()], [other])
        self.assertEqual(hosts.live_hosts(now=time.time() + 60), [], "no recent heartbeat = stopped")
        gone = dead_pid()
        core.write_json_atomic(hosts.hosts_dir() / f"{gone}.json", {"pid": gone, "role": "hub", "ts": time.time()})
        recycled = hosts.hosts_dir() / f"{other}.json"
        core.write_json_atomic(recycled, {"pid": other, "role": "hub", "start": 1.0, "ts": time.time()})
        self.assertEqual(hosts.live_hubs(), [], "a dead process or recycled pid does not count")
        self.assertFalse((hosts.hosts_dir() / f"{gone}.json").exists())
        hosts.retire()
        self.assertEqual(hosts.live_hosts(), [])


class FakeClient:
    def __init__(self, behavior):
        self.behavior, self.calls = behavior, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def rpc(self, method, **params):
        self.calls.append((method, params))
        return self.behavior(method, params)


def install_fake_gateway(test, behavior):
    """Replace ``hermes_cli.gateway_client`` with a fake client; return the client for inspection."""
    class GatewayClientError(ValueError):
        pass

    class GatewayRPCError(GatewayClientError):
        pass

    client = FakeClient(behavior)
    mod = types.ModuleType("hermes_cli.gateway_client")
    setattr(mod, "GatewayClientError", GatewayClientError)
    setattr(mod, "GatewayRPCError", GatewayRPCError)
    setattr(mod, "connect_gateway", lambda: client)
    saved = {name: sys.modules.get(name) for name in ("hermes_cli", "hermes_cli.gateway_client")}
    sys.modules.setdefault("hermes_cli", types.ModuleType("hermes_cli"))
    sys.modules["hermes_cli.gateway_client"] = mod

    def restore():
        for name, value in saved.items():
            sys.modules.pop(name, None) if value is None else sys.modules.__setitem__(name, value)
    test.addCleanup(restore)
    return client, GatewayRPCError, GatewayClientError


def run(coro):
    return asyncio.run(coro)


class GatewayTests(Base):
    def test_submit_resumes_then_queues_with_the_message_id(self):
        client, _, _ = install_fake_gateway(self, lambda m, p: {"admission_id": "adm", "status": "queued"})
        receipt = run(gateway.LiveGateway().submit(OPS, "text", input_id="m-0123456789ab"))
        self.assertEqual(receipt["admission_id"], "adm")
        self.assertEqual([c[0] for c in client.calls], ["session.resume", "prompt.submit"])
        self.assertEqual(client.calls[1][1], {"session_id": OPS, "input_id": "m-0123456789ab", "text": "text"})

    def test_refusals_are_distinguished(self):
        cases = {"not_found": "session_not_found", "runtime_coordination_required": "held_by_desktop", "other": "resume_refused"}
        for reason, code in cases.items():
            holder = {}
            def behavior(method, params, reason=reason):
                if method == "session.resume":
                    raise holder["rpc"](reason)
                return {}
            client, holder["rpc"], _ = install_fake_gateway(self, behavior)
            with self.assertRaises(BridgeError) as cm:
                run(gateway.LiveGateway().submit(LEGACY, "x"))
            self.assertEqual(cm.exception.code, code)
            self.assertEqual([c[0] for c in client.calls], ["session.resume"], "nothing is queued after a refusal")

    def test_submit_refusal_and_lost_connection(self):
        holder = {}
        def refuse(method, params):
            if method == "prompt.submit":
                raise holder["rpc"]("queue_full")
            return {}
        _, holder["rpc"], _ = install_fake_gateway(self, refuse)
        with self.assertRaises(BridgeError) as cm:
            run(gateway.LiveGateway().submit(OPS, "x"))
        self.assertEqual(cm.exception.code, "submit_refused")

        def drop(method, params):
            raise holder["client"]("disconnected")
        _, _, holder["client"] = install_fake_gateway(self, drop)
        with self.assertRaises(BridgeError) as cm:
            run(gateway.LiveGateway().submit(OPS, "x"))
        self.assertEqual(cm.exception.code, "gateway_unavailable")

    def test_create_detaches_and_reports_whether_the_chat_is_really_new(self):
        client, _, _ = install_fake_gateway(self, lambda m, p: {"session_id": "local-new", "message_count": 0, "subscription_id": "s1"}
                                            if m == "session.create" else {})
        made = run(gateway.LiveGateway().create("New agent", cwd="/x", model=None, skills=[]))
        self.assertEqual(made, {"session_id": "local-new", "message_count": 0})
        method, params = client.calls[0]
        self.assertEqual((method, params["title"], params["source"], params["cwd"]), ("session.create", "New agent", "cli", "/x"))
        self.assertNotIn("model", params)
        self.assertNotIn("skills", params)
        self.assertEqual(client.calls[1], ("session.detach", {"session_id": "local-new", "subscription_id": "s1"}))

    def test_inventory_survives_a_gateway_that_is_down(self):
        def down(method, params):
            raise OSError("socket closed")
        install_fake_gateway(self, down)
        make_db(Path(os.environ["CHATBRIDGE_STATE_DB"]))
        inv = run(gateway.LiveGateway().inventory())
        self.assertEqual({r["id"] for r in inv.rows}, {"local-ok", "local-ended"})
        self.assertTrue(any("gateway unavailable" in w for w in inv.warnings))

    def test_inventory_annotates_hub_state_from_disk(self):
        install_fake_gateway(self, lambda m, p: {"sessions": []})
        make_db(Path(os.environ["CHATBRIDGE_STATE_DB"]))
        hub = self.other_process()
        self.announce_hub(hub)
        self.set_turns({"local-grandchild": {"writer_pid": hub, "started_at": 1.0}})
        row = by_id(run(gateway.LiveGateway().inventory()).rows)["local-ok"]
        self.assertEqual((row["state"], row["via"], row["hub_turn"]["pid"]), ("running", "hub", hub))

    def test_run_sync_works_from_a_thread_that_already_has_a_loop(self):
        async def outer():
            async def inner():
                return 42
            return gateway.run_sync(inner())
        self.assertEqual(asyncio.run(outer()), 42)

        async def boom():
            raise BridgeError("x", "y")
        with self.assertRaises(BridgeError):
            gateway.run_sync(boom())


if __name__ == "__main__":
    unittest.main()
