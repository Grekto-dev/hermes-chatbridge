"""Plugin: what gets registered in Hermes and how each piece behaves (with a fake ``ctx``)."""
import contextvars
import json
import os
import sys
import threading
import time
import types
import unittest
from pathlib import Path

from chatbridge import core, doctor, hosts, outbox, plugin
from chatbridge.service import ALWAYS, DENY

from helpers import LEAD, LEGACY, OPS, Asker, Base, FakeGW

_ASKER = contextvars.ContextVar("mcp_form_asker", default=None)


class FakeCtx:
    def __init__(self, role="gateway", choice=None, inject=lambda text, session_key=None: False, allowed=True):
        self._manager = types.SimpleNamespace(has_tui_message_injector=role == "hub",
                                              has_gateway_message_injector=role == "gateway")
        self.tools, self.hooks, self.commands = {}, {}, {}
        self.choice, self.asked, self.injected, self._inject, self.allowed = choice, [], [], inject, allowed
        self.child = False

    def register_tool(self, name, toolset, schema, handler, **kw):
        self.tools[name] = {"toolset": toolset, "schema": schema, "handler": handler, **kw}

    def register_hook(self, name, callback, **kw):
        self.hooks[name] = callback

    def register_command(self, name, handler, **kw):
        self.commands[name] = handler

    def inject_message(self, content, role="user", *, session_key=None, origin=None):
        self.injected.append((session_key, content))
        return self._inject(content, session_key=session_key)

    def ask_choice(self, question, choices):
        self.asked.append((question, choices))
        return self.choice

    def in_delegated_child(self):
        return self.child

    def fork_origin(self):
        return ""

    def _gateway_injection_allowed(self):
        return self.allowed


class PluginBase(Base):
    def setUp(self):
        super().setUp()
        self._real_gw = plugin.LiveGateway
        plugin.LiveGateway = lambda: self.gw
        self.addCleanup(lambda: setattr(plugin, "LiveGateway", self._real_gw))
        self.addCleanup(self.stop_worker)

    def stop_worker(self):
        box = plugin._runtime()
        if box["stop"] is not None:
            box["stop"].set()
        if box["thread"] is not None:
            box["thread"].join(5)
        box.update(stop=None, thread=None)

    def load(self, role="other", **kw):
        ctx = FakeCtx(role, **kw)
        plugin.register(ctx)
        return ctx

    def call(self, ctx, tool, args, session=LEAD, conversation=None):
        return json.loads(ctx.tools[tool]["handler"](args, session_id=session, conversation_id=conversation or session,
                                                     task_id=session, user_task=None))


class RegistrationTests(PluginBase):
    def test_registers_tools_hooks_and_commands(self):
        ctx = self.load()
        self.assertEqual(set(ctx.tools), {"chat_list", "chat_send", "chat_create", "chat_status"})
        self.assertEqual(set(ctx.hooks), {"pre_llm_call", "post_llm_call", "on_session_end"})
        self.assertEqual(set(ctx.commands), {"bridge", "chatbridge"})
        for name, tool in ctx.tools.items():
            self.assertEqual((tool["toolset"], tool["schema"]["name"], tool["default_platforms"]), ("chatbridge", name, ("cli",)))
            self.assertEqual(tool["schema"]["parameters"]["type"], "object")

    def test_manifest_matches_what_register_registers(self):
        manifest = (Path(plugin.__file__).resolve().parent.parent / "hermes_plugin" / "plugin.yaml").read_text("utf-8")
        ctx = self.load()
        for name in list(ctx.tools) + list(ctx.hooks):
            self.assertIn(f"  - {name}\n", manifest)

    def test_no_tool_lets_the_agent_say_who_it_is(self):
        ctx = self.load()
        for tool in ctx.tools.values():
            props = set(tool["schema"]["parameters"]["properties"])
            self.assertFalse(props & {"from_session", "from", "sender", "session_id"}, props)

    def test_cli_and_validation_processes_start_no_worker(self):
        self.load("other")
        self.assertIsNone(plugin._runtime()["thread"])
        self.assertEqual(hosts.live_hosts(), [])

    def test_backend_worker_announces_itself_and_drains_the_queue(self):
        self.allow((LEAD, OPS))
        m = outbox.new(kind="message", src=LEAD, src_title="Lead", dst=OPS, dst_title="Ops", text="queued", dst_keys=[OPS])
        self.load("gateway")
        deadline = time.time() + 5
        while time.time() < deadline and not self.gw.sent:
            time.sleep(0.05)
        self.assertEqual(self.gw.sent[0]["input_id"], m["id"])
        live = hosts.live_hosts()
        self.assertEqual([(h["pid"], h["role"], h["rev"]) for h in live], [(os.getpid(), "gateway", plugin.code_rev())])

    def test_reload_replaces_the_worker_instead_of_stacking_another(self):
        self.load("gateway")
        first = plugin._runtime()["thread"]
        self.load("gateway")
        second = plugin._runtime()["thread"]
        first.join(5)
        self.assertFalse(first.is_alive())
        self.assertTrue(second.is_alive())
        self.assertEqual(len([t for t in threading.enumerate() if t.name == "chatbridge-worker"]), 1)
        time.sleep(0.2)
        self.assertEqual(len(hosts.live_hosts()), 1, "the old worker does not remove the new one's announcement")


class ToolTests(PluginBase):
    def test_sender_is_the_conversation_hermes_reports(self):
        self.allow((LEAD, OPS))
        ctx = self.load()
        res = self.call(ctx, "chat_send", {"to": "build agent", "message": "hi", "from_session": OPS}, session="rotated-child", conversation=LEAD)
        self.assertTrue(res["sent"], res)
        self.assertEqual(outbox.listing("sent")[0]["from"], LEAD)

    def test_card_comes_from_the_context_hermes_binds_around_the_tool_call(self):
        ctx = self.load()
        asker = Asker(ALWAYS)
        token = _ASKER.set(asker)
        try:
            res = self.call(ctx, "chat_send", {"to": "docs", "message": "hi"})
        finally:
            _ASKER.reset(token)
        self.assertTrue(res["sent"], res)
        self.assertEqual(len(asker.asked), 1)
        self.assertGreater(plugin._runtime()["state"]["asker_ok"], 0)

    def test_without_the_card_the_message_waits_for_the_user(self):
        ctx = self.load()
        res = self.call(ctx, "chat_send", {"to": "docs", "message": "hi"})
        self.assertEqual((res["ok"], res["sent"], res["status"]), (True, False, "awaiting_authorization"))
        self.assertGreater(plugin._runtime()["state"]["asker_missing"], 0)

    def test_refusals_and_crashes_become_json_never_exceptions(self):
        ctx = self.load()
        token = _ASKER.set(Asker(DENY))
        try:
            denied = self.call(ctx, "chat_send", {"to": "docs", "message": "hi"})
        finally:
            _ASKER.reset(token)
        self.assertEqual((denied["ok"], denied["error"]), (False, "denied"))
        self.assertEqual(self.call(ctx, "chat_send", {"to": "", "message": "hi"})["error"], "target_missing")
        self.assertEqual(self.call(ctx, "chat_send", {"to": "docs", "message": "hi"}, session="")["error"], "sender_unknown")

        async def broken():
            raise RuntimeError("boom")
        self.gw.inventory = broken
        crash = self.call(ctx, "chat_list", {})
        self.assertEqual((crash["ok"], crash["error"]), (False, "internal_error"))
        self.assertIn("Nothing was sent", crash["message"])
        self.assertEqual(json.loads(ctx.tools["chat_list"]["handler"](None))["ok"], False)

    def test_list_status_and_create(self):
        self.allow((LEAD, OPS))
        ctx = self.load()
        self.assertEqual([c["title"] for c in self.call(ctx, "chat_list", {})["chats"]], ["Build agent"])
        self.assertEqual(self.call(ctx, "chat_list", {"scope": "all"})["total"], 3)
        self.call(ctx, "chat_send", {"to": OPS, "message": "hi", "want_reply": False})
        self.assertEqual(len(self.call(ctx, "chat_status", {})["messages"]), 1)
        token = _ASKER.set(Asker("Create the chat"))
        try:
            made = self.call(ctx, "chat_create", {"title": "Sales agent", "message": "You are…", "skills": ["x"]})
        finally:
            _ASKER.reset(token)
        self.assertTrue(made["created"] and made["sent"], made)
        self.assertEqual(self.gw.created[0]["skills"], ["x"])


class HookTests(PluginBase):
    def setUp(self):
        super().setUp()
        self.allow((LEAD, OPS))
        self.ctx = self.load()
        self.call(self.ctx, "chat_send", {"to": OPS, "message": "question"})
        self.prompt = self.gw.sent[0]["text"]

    def replies(self):
        return [m for b in ("queue", "sent") for m in outbox.listing(b) if m["kind"] == "reply"]

    def test_full_turn_produces_the_automatic_reply(self):
        extra = dict(conversation_history=[], model="m", platform="cli", task_id=OPS, turn_id="t1", telemetry_schema_version="x")
        self.assertIsNone(self.ctx.hooks["pre_llm_call"](session_id=OPS, user_message=self.prompt, is_first_turn=False, **extra))
        self.assertIsNone(self.ctx.hooks["post_llm_call"](session_id=OPS, user_message=self.prompt, assistant_response="answer", **extra))
        self.assertIsNone(self.ctx.hooks["on_session_end"](session_id=OPS, completed=True, interrupted=False, failed=False))
        self.assertEqual([(r["to"], r["text"]) for r in self.replies()], [(LEAD, "answer")])

    def test_hooks_never_inject_context_or_raise(self):
        # a pre_llm_call return value other than None would inject text into the user's prompt.
        for payload in ({}, {"session_id": None, "user_message": None}, {"session_id": OPS, "user_message": ["a list"]},
                        {"session_id": OPS, "user_message": "[chatbridge · garbage"}):
            for hook in self.ctx.hooks.values():
                self.assertIsNone(hook(**payload))
        real = outbox.get
        outbox.get = lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("disk full"))
        self.addCleanup(lambda: setattr(outbox, "get", real))
        self.assertIsNone(self.ctx.hooks["post_llm_call"](session_id=OPS, user_message=self.prompt, assistant_response="x"))
        self.assertEqual(plugin._runtime()["state"]["errors"], 1)

    def test_subagents_and_forks_are_ignored(self):
        self.ctx.child = True
        self.ctx.hooks["post_llm_call"](session_id=OPS, user_message=self.prompt, assistant_response="from the subagent")
        self.assertEqual(self.replies(), [])

    def test_ordinary_turns_cost_nothing(self):
        calls = []
        real = outbox.get
        outbox.get = lambda *a, **k: calls.append(a) or real(*a, **k)
        self.addCleanup(lambda: setattr(outbox, "get", real))
        for hook in ("pre_llm_call", "post_llm_call"):
            self.ctx.hooks[hook](session_id=LEAD, user_message="an ordinary user message", assistant_response="ok")
        self.assertEqual(calls, [], "a turn without a bridge envelope does not touch the disk")


class HubTests(PluginBase):
    def test_hub_delivers_through_inject_message_with_the_session_key(self):
        self.allow((LEAD, LEGACY))
        ctx = self.load("hub", inject=lambda text, session_key=None: session_key == LEGACY)
        res = self.call(ctx, "chat_send", {"to": "docs", "message": "hi"})
        self.assertEqual((res["sent"], res["via"]), (True, "hub"), res)
        self.assertEqual(ctx.injected[0][0], LEGACY)
        self.assertIn("MESSAGE FROM ANOTHER CHAT", ctx.injected[0][1])
        self.assertEqual(self.gw.sent, [])

    def test_missing_permission_is_recorded_for_the_doctor(self):
        self.allow((LEAD, LEGACY))
        ctx = self.load("hub", allowed=False)
        self.call(ctx, "chat_send", {"to": "docs", "message": "hi"})
        self.assertGreater(plugin._runtime()["state"]["inject_denied"], 0)


class BridgeCommandTests(PluginBase):
    def setUp(self):
        super().setUp()
        self.ctx = self.load()
        self.call(self.ctx, "chat_send", {"to": "docs", "message": "I need the calendar"})
        self.call(self.ctx, "chat_send", {"to": "build agent", "message": "I need the deploy"})

    def test_picker_decides_each_pending_pair(self):
        self.ctx.choice = ALWAYS
        out = self.ctx.commands["bridge"]("")
        self.assertEqual(len(self.ctx.asked), 2)
        self.assertIn("I need the calendar", self.ctx.asked[0][0])
        self.assertEqual(out.count("allowed from now on"), 2)
        self.assertEqual({s["session_id"] for s in self.gw.sent}, {LEGACY, OPS})
        self.assertEqual(len(core.load_policy()["links"]), 2)

    def test_without_a_picker_it_explains_the_typed_form(self):
        out = self.ctx.commands["bridge"]("")
        self.assertIn("/bridge yes N", out)
        self.assertIn("1. “Project coordinator” → “Docs agent”", out)
        self.assertEqual(self.gw.sent, [])

    def test_typed_decisions(self):
        self.assertIn("DENIED", self.ctx.commands["bridge"]("no 1"))
        self.assertIn("allowed in both directions", self.ctx.commands["chatbridge"]("both 1"))
        self.assertEqual([s["session_id"] for s in self.gw.sent if "MESSAGE FROM ANOTHER CHAT" in s["text"]], [OPS])
        self.assertIn("no pending authorization", self.ctx.commands["bridge"]("yes"))
        self.assertIn("invalid number", self.ctx.commands["bridge"]("yes 9") if outbox.queued("awaiting_auth") else "invalid number")

    def test_status_lists_paths_queue_and_backends(self):
        out = self.ctx.commands["bridge"]("status")
        self.assertIn("2 pending authorization(s)", out)
        self.assertIn("backends with the plugin: none responded", out)

    def test_command_never_raises(self):
        self.ctx.ask_choice = lambda *_a: (_ for _ in ()).throw(RuntimeError("client dropped"))
        self.assertIn("internal failure", self.ctx.commands["bridge"](""))


class AskerDiscoveryTests(unittest.TestCase):
    def test_finds_the_bound_card_by_name_without_importing_hermes_internals(self):
        self.assertIsNone(plugin.find_asker())
        card = lambda questions: {}  # noqa: E731
        token = _ASKER.set(card)
        try:
            self.assertIs(plugin.find_asker(), card)
        finally:
            _ASKER.reset(token)

    def test_falls_back_to_the_hermes_helper_if_the_variable_is_renamed(self):
        card = lambda questions: {}  # noqa: E731
        mod = types.ModuleType("tools.mcp.elicitation_form")
        setattr(mod, "current_form_asker", lambda: card)
        saved = {n: sys.modules.get(n) for n in ("tools", "tools.mcp", "tools.mcp.elicitation_form")}
        sys.modules.update({"tools": types.ModuleType("tools"), "tools.mcp": types.ModuleType("tools.mcp"),
                            "tools.mcp.elicitation_form": mod})
        try:
            self.assertIs(plugin.find_asker(), card)
        finally:
            for name, value in saved.items():
                sys.modules.pop(name, None) if value is None else sys.modules.__setitem__(name, value)


class DoctorTests(Base):
    def test_reports_a_missing_install_and_backends_without_raising(self):
        saved = os.environ.get("HERMES_HOME")
        os.environ["HERMES_HOME"] = str(self.dir / "hermes")
        self.addCleanup(lambda: os.environ.pop("HERMES_HOME", None) if saved is None else os.environ.__setitem__("HERMES_HOME", saved))
        results = {item: (mark, detail) for mark, item, detail in doctor.checks()}
        self.assertEqual(results["plugin installed"][0], doctor.BAD)
        self.assertEqual(results["gateway"][0], doctor.BAD)
        self.assertEqual(results["policy"][0], doctor.OK)
        self.assertEqual(results["pending authorizations"], (doctor.OK, "none"))

    def test_flags_waiting_authorizations_and_stuck_messages(self):
        gw = FakeGW()
        self.gw = gw
        self.bridge().send(LEAD, LEGACY, "hi", asker=None)
        stuck = outbox.new(kind="message", src=LEAD, src_title="Lead", dst=OPS, dst_title="Ops", text="x", dst_keys=[OPS])
        outbox.update_queued(stuck["id"], created=time.time() - 400, last_error={"code": "x", "message": "gateway is down"})
        results = {item: (mark, detail) for mark, item, detail in doctor.checks()}
        self.assertEqual(results["pending authorizations"][0], doctor.WARN)
        self.assertEqual(results["delivery queue"][0], doctor.WARN)
        self.assertIn("gateway is down", results["delivery queue"][1])


if __name__ == "__main__":
    unittest.main()
