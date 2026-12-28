"""Hermes plugin: tools, hooks, the /bridge command and the delivery worker.

It is loaded inside EVERY Hermes backend (the gateway and the ``hermes serve`` Hub). The same code serves
both; what differs is the role of the process (``hosts.detect_role``): only a Hub delivers in-process.

Hermes surfaces used (all documented in the plugin guide, except the one marked):

- ``ctx.register_tool`` / ``register_hook`` / ``register_command`` / ``ask_choice``;
- a tool handler receives ``session_id`` and ``conversation_id`` from Hermes itself: that is where the
  sender chat's identity comes from (the agent neither states it nor can forge it through an argument);
- hooks ``pre_llm_call`` / ``post_llm_call`` / ``on_session_end``: lifecycle of the destination turn;
- ``ctx.inject_message(session_key=…)``: queues into a chat THIS process hosts, without interrupting it
  (requires ``plugins.entries.chatbridge.allow_gateway_injection: true``);
- NOT documented: the choice card opened from inside a tool uses the context variable that Hermes binds
  around every tool call for MCP server elicitation (``mcp_form_asker``). If an update removes it,
  ``find_asker`` returns None and authorization falls back to the documented path: the message is kept
  and the user releases it with ``/bridge`` or through the CLI.
"""
from __future__ import annotations

import contextvars
import hashlib
import importlib
import json
import logging
import os
import sys
import threading
import time
import types
from pathlib import Path

from . import core, hosts, outbox
from .core import BridgeError
from .gateway import LiveGateway
from .router import Router
from .service import ALWAYS, BOTH, DENY, ONCE, Bridge, describe

logger = logging.getLogger("chatbridge")
PLUGIN_ID = "chatbridge"
TOOLSET = "chatbridge"
_ASKER_VAR = "mcp_form_asker"
_ASKER_MODULES = ("tools.mcp.elicitation_form", "tools.mcp_elicitation_form")


def code_rev() -> str:
    """Fingerprint of the loaded code, so the doctor can flag a backend running an old version."""
    digest = hashlib.sha256()
    for path in sorted(Path(__file__).parent.glob("*.py")):
        digest.update(path.name.encode() + b"\0" + path.read_bytes())
    return digest.hexdigest()[:12]


def find_asker():
    """The choice card of the chat calling the tool, or None (see the module header)."""
    for var, value in contextvars.copy_context().items():
        if getattr(var, "name", "") == _ASKER_VAR and callable(value):
            return value
    for name in _ASKER_MODULES:
        try:
            value = importlib.import_module(name).current_form_asker()
        except Exception:  # noqa: BLE001 - module moved or missing: try the next one
            continue
        if callable(value):
            return value
    return None


def _runtime() -> dict:
    """Keeps the worker across plugin reloads (survives the swap of the ``chatbridge.*`` modules)."""
    mod = sys.modules.get("_chatbridge_runtime")
    if mod is None:
        mod = sys.modules["_chatbridge_runtime"] = types.ModuleType("_chatbridge_runtime")
    return mod.__dict__.setdefault("box", {"stop": None, "thread": None, "state": {}})


def _json(data) -> str:
    return json.dumps(data, ensure_ascii=False)


def _guard(fn):
    """A tool handler never raises: every refusal becomes JSON with a stable code."""
    def wrapped(args, **kwargs):
        try:
            return _json(fn(args if isinstance(args, dict) else {}, **kwargs))
        except BridgeError as exc:
            return _json({"ok": False, "error": exc.code, "message": exc.message})
        except Exception as exc:  # noqa: BLE001
            logger.exception("chatbridge: unexpected failure in %s", getattr(fn, "__name__", "?"))
            return _json({"ok": False, "error": "internal_error",
                          "message": f"Internal chatbridge failure ({type(exc).__name__}: {str(exc)[:200]}). "
                                     "Nothing was sent. Run `chatbridge doctor` and tell the user."})
    wrapped.__name__ = getattr(fn, "__name__", "handler")
    return wrapped


SCHEMAS = {
    "chat_list": {
        "name": "chat_list",
        "description": ("Lists the other Hermes chats this chat can talk to through the bridge (chatbridge). "
                        "scope=\"allowed\" (default) shows the ones the user already allowed; scope=\"all\" shows all. "
                        "Use it before chat_send when you don't know the exact title or id."),
        "parameters": {"type": "object", "properties": {
            "scope": {"type": "string", "enum": ["allowed", "all"], "description": "allowed (default) or all"},
            "query": {"type": "string", "description": "part of the title or @alias to filter by"},
            "limit": {"type": "integer", "description": "maximum number of items (default 50)"}}, "required": []},
    },
    "chat_send": {
        "name": "chat_send",
        "description": ("Sends a message to ANOTHER Hermes chat (another agent). Asynchronous: the message becomes a turn "
                        "in the destination chat and its FINAL ANSWER comes back on its own, later, as a new message in this "
                        "chat. After sending, end your turn or carry on with other work: don't wait, don't resend. "
                        "The first time for a destination the user authorizes it on a card; if they don't answer, the message "
                        "is kept and goes out once they authorize it. Use only when the user asks you to talk to another "
                        "chat or when you are answering a request that arrived through the bridge."),
        "parameters": {"type": "object", "properties": {
            "to": {"type": "string", "description": "destination: title, unique part of the title, chat id or @alias"},
            "message": {"type": "string", "description": "complete, self-contained text (the other chat does not see this "
                                                         "conversation); for long content, write a file and send its absolute path"},
            "want_reply": {"type": "boolean", "description": "false to just notify, with no reply (default true)"}},
            "required": ["to", "message"]},
    },
    "chat_create": {
        "name": "chat_create",
        "description": ("Creates a NEW Hermes chat (another agent, with empty context) and sends it the first message. "
                        "The user confirms the creation on a card. The new chat is allowed to talk with this one in both "
                        "directions, and its answer comes back on its own as a new message here. Use only when the user "
                        "asks you to create a new chat or agent."),
        "parameters": {"type": "object", "properties": {
            "title": {"type": "string", "description": "title of the new chat (3 to 80 characters, not already in use)"},
            "message": {"type": "string", "description": "first message: say who it is, the goal and the context it needs"},
            "cwd": {"type": "string", "description": "working folder of the new chat (absolute path; optional)"},
            "model": {"type": "string", "description": "model of the new chat (optional; defaults to the profile's)"},
            "skills": {"type": "array", "items": {"type": "string"}, "description": "skills to load in the new chat (optional)"}},
            "required": ["title", "message"]},
    },
    "chat_status": {
        "name": "chat_status",
        "description": ("Shows where the messages THIS chat sent through the bridge currently are (awaiting authorization, "
                        "queued, delivered, being processed, answered). Use it when the user asks or a reply is slow; "
                        "don't use it to poll in a loop."),
        "parameters": {"type": "object", "properties": {
            "message_id": {"type": "string", "description": "id of a message (m-…); empty = the most recent ones"}},
            "required": []},
    },
}


def register(ctx) -> None:
    role = hosts.detect_role(ctx)
    runtime = _runtime()
    if runtime["stop"] is not None:     # plugin reload: stop the previous version's worker
        runtime["stop"].set()
    stop, wake = threading.Event(), threading.Event()
    runtime["stop"] = stop
    state = runtime["state"] = {"role": role, "rev": code_rev(), "loaded": time.time(), "asker_ok": 0.0,
                             "asker_missing": 0.0, "inject_denied": 0.0, "errors": 0, "last_error": ""}

    def inject(session_key: str, text: str) -> bool:
        ok = bool(ctx.inject_message(text, session_key=session_key))
        if not ok and not _injection_allowed(ctx):
            state["inject_denied"] = time.time()
        return ok

    gw = LiveGateway()
    router = Router(gw, role=role, inject=inject if role == "hub" else None)
    bridge = Bridge(gw, router, on_enqueue=wake.set)

    # ── tools ────────────────────────────────────────────────────────────────
    def who(kwargs) -> tuple[str, str]:
        session = str(kwargs.get("session_id") or "")
        return str(kwargs.get("conversation_id") or session), session

    def asker():
        found = find_asker()
        state["asker_ok" if found else "asker_missing"] = time.time()
        return found

    def chat_list(args, **kwargs):
        sender, _ = who(kwargs)
        return bridge.list_chats(sender, scope=str(args.get("scope") or "allowed"), query=str(args.get("query") or ""),
                                 limit=int(args.get("limit") or 50))

    def chat_send(args, **kwargs):
        sender, session = who(kwargs)
        return bridge.send(sender, str(args.get("to") or ""), str(args.get("message") or ""),
                           want_reply=args.get("want_reply") is not False, asker=asker(), session_id=session)

    def chat_create(args, **kwargs):
        sender, session = who(kwargs)
        skills = args.get("skills")
        return bridge.create(sender, str(args.get("title") or ""), str(args.get("message") or ""), asker=asker(),
                             session_id=session, cwd=str(args.get("cwd") or "") or None,
                             model=str(args.get("model") or "") or None,
                             skills=[str(s) for s in skills] if isinstance(skills, list) and skills else None)

    def chat_status(args, **kwargs):
        sender, _ = who(kwargs)
        return bridge.status(sender, str(args.get("message_id") or ""))

    for name, fn in (("chat_list", chat_list), ("chat_send", chat_send), ("chat_create", chat_create),
                     ("chat_status", chat_status)):
        ctx.register_tool(name=name, toolset=TOOLSET, schema=SCHEMAS[name], handler=_guard(fn),
                          description=SCHEMAS[name]["description"], default_platforms=("cli",))

    # ── hooks: lifecycle of the destination turn ─────────────────────────────
    def side_context() -> bool:
        """Subagent or fork (background review, /btw): not the chat's own turn."""
        try:
            return bool(ctx.in_delegated_child()) or bool(ctx.fork_origin())
        except Exception:  # noqa: BLE001 - older Hermes without these methods
            return False

    def safe(fn):
        def hook(**kw):
            try:
                if not side_context():
                    fn(**kw)
            except Exception as exc:  # noqa: BLE001 - a hook never takes the turn down
                state["errors"] += 1
                state["last_error"] = f"{getattr(fn, '__name__', 'hook')}: {type(exc).__name__}: {str(exc)[:160]}"
                logger.exception("chatbridge: hook failed")
            return None  # never injects context or blocks the turn
        return hook

    def on_pre(session_id="", user_message=None, **_):
        if isinstance(user_message, str) and "[chatbridge · " in user_message:
            bridge.turn_started(str(session_id or ""), user_message)
        else:
            bridge.turns.pop(str(session_id or ""), None)

    def on_post(session_id="", user_message=None, assistant_response=None, **_):
        if isinstance(user_message, str) and "[chatbridge · " in user_message:
            bridge.turn_replied(str(session_id or ""), user_message, assistant_response)

    def on_end(session_id="", **kw):
        if str(session_id or "") in bridge.turns:
            bridge.turn_ended(str(session_id), completed=kw.get("completed"), interrupted=kw.get("interrupted"),
                              failed=kw.get("failed"))

    ctx.register_hook("pre_llm_call", safe(on_pre))
    ctx.register_hook("post_llm_call", safe(on_post))
    ctx.register_hook("on_session_end", safe(on_end))

    # ── /bridge: the user decides the pending authorizations ─────────────────
    def bridge_command(raw_args: str = "", **_kw) -> str:
        try:
            return _bridge_command(ctx, bridge, (raw_args or "").split())
        except BridgeError as exc:
            return f"chatbridge: {exc.message}"
        except Exception as exc:  # noqa: BLE001
            logger.exception("chatbridge: /bridge failed")
            return f"chatbridge: internal failure ({type(exc).__name__}: {str(exc)[:200]})."

    for name in ("bridge", "chatbridge"):
        ctx.register_command(name, handler=bridge_command, args_hint="[yes|both|once|no N] | status",
                             description="chatbridge: authorize messages between chats and see the queue")

    # ── worker: delivers what is queued, repairs what broke, notifies whoever is waiting ──
    if role in ("hub", "gateway"):
        def loop():
            last_slow = last_beat = 0.0
            while not stop.is_set():
                try:
                    if time.time() - last_beat >= hosts.BEAT_S:
                        last_beat = time.time()
                        hosts.beat(role, rev=state["rev"], loaded=state["loaded"], asker_ok=state["asker_ok"],
                                   asker_missing=state["asker_missing"], inject_denied=state["inject_denied"],
                                   inject_allowed=_injection_allowed(ctx) if role == "hub" else None,
                                   errors=state["errors"], last_error=state["last_error"])
                    router.pump()
                    if time.time() - last_slow > 10:
                        last_slow = time.time()
                        outbox.recover()
                        bridge.watch()
                except Exception as exc:  # noqa: BLE001 - the worker must not die
                    state["errors"] += 1
                    state["last_error"] = f"worker: {type(exc).__name__}: {str(exc)[:160]}"
                    logger.exception("chatbridge: worker pass failed")
                wake.wait(1.0)
                wake.clear()
            if runtime["stop"] is stop:
                hosts.retire()

        thread = threading.Thread(target=loop, name="chatbridge-worker", daemon=True)
        runtime["thread"] = thread
        thread.start()
    logger.info("chatbridge loaded: role=%s rev=%s pid=%s", role, state["rev"], os.getpid())


def _injection_allowed(ctx) -> bool | None:
    """Is the ``allow_gateway_injection`` permission granted? None = could not tell."""
    try:
        return bool(ctx._gateway_injection_allowed())  # noqa: SLF001 - only so the doctor can state the reason
    except Exception:  # noqa: BLE001
        return None


_WORDS = {"yes": ALWAYS, "y": ALWAYS, "both": BOTH, "2": BOTH, "once": ONCE, "1x": ONCE, "no": DENY, "n": DENY}


def _bridge_command(ctx, bridge: Bridge, args: list[str]) -> str:
    reqs = bridge.requests()
    if args and args[0].casefold() in ("status", "queue"):
        return _status_text(bridge, reqs)
    if args and args[0].casefold() in _WORDS:
        if not reqs:
            return "chatbridge: there is no pending authorization."
        try:
            index = int(args[1]) - 1 if len(args) > 1 else 0
            req = reqs[index]
        except (ValueError, IndexError):
            return f"chatbridge: invalid number; there are {len(reqs)} request(s). Type /bridge to see them."
        return _apply(bridge, req, _WORDS[args[0].casefold()], "slash")
    if not reqs:
        return _status_text(bridge, reqs)
    lines = []
    for number, req in enumerate(reqs[:5], 1):
        question = (f"chatbridge · authorization {number}/{len(reqs)}\nChat “{req['from_title'] or '(untitled)'}” wants to "
                    f"send {len(req['messages'])} message(s) to chat “{req['to_title'] or '(untitled)'}”.\n\n"
                    f"Preview: “{req['messages'][0]['preview']}”")
        choice = ctx.ask_choice(question, [ALWAYS, BOTH, ONCE, DENY])
        if choice is None:
            lines.append(_usage(reqs))
            break
        lines.append(_apply(bridge, req, choice, "slash"))
    return "\n".join(lines)


def _apply(bridge: Bridge, req: dict, decision: str, by: str) -> str:
    res = bridge.decide(req["from"], req["to"], decision, by=by)
    pair = f"“{req['from_title'] or req['from'][:14]}” → “{req['to_title'] or req['to'][:14]}”"
    if decision == DENY:
        return f"chatbridge: DENIED {pair}; {len(res['denied'])} message(s) discarded."
    scope = {ALWAYS: "allowed from now on", BOTH: "allowed in both directions", ONCE: "allowed for these messages only"}[decision]
    return f"chatbridge: {pair} {scope}; {len(res['released'])} message(s) sent on for delivery."


def _usage(reqs: list[dict]) -> str:
    lines = ["chatbridge: pending authorizations:"]
    for number, req in enumerate(reqs, 1):
        lines.append(f"  {number}. “{req['from_title']}” → “{req['to_title']}”: “{req['messages'][0]['preview']}”")
    lines.append("Reply with: /bridge yes N · /bridge both N · /bridge once N · /bridge no N")
    return "\n".join(lines)


def _status_text(bridge: Bridge, reqs: list[dict]) -> str:
    policy = core.load_policy()
    waiting = outbox.queued("pending")
    lines = [f"chatbridge: {len(policy['links'])} allowed link(s), {len(reqs)} pending authorization(s), "
             f"{len(waiting)} message(s) in the delivery queue."]
    for m in waiting[:5]:
        lines.append("  · " + describe(m)["stage"] + f" → “{m.get('to_title')}” ({m['id']})")
    if reqs:
        lines.append(_usage(reqs))
    live = hosts.live_hosts()
    lines.append("backends with the plugin: " + (", ".join(f"{h['role']} (pid {h['pid']})" for h in live) or "none responded"))
    return "\n".join(lines)
