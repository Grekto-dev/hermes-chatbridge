"""``chatbridge doctor``: checks, without sending anything to anyone, that the bridge is healthy.

It exists because the bridge depends on things that change outside of it: Hermes updates, a backend
restarts without the plugin, a permission disappears from ``config.yaml``. Each item below is a
possible cause of a message that never arrives.
"""
from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

from . import core, hosts, outbox
from .plugin import PLUGIN_ID, TOOLSET, code_rev

OK, WARN, BAD = "✓", "⚠", "✗"


def _config() -> dict | None:
    """config.yaml as Hermes sees it; falls back to a plain YAML reader outside the Hermes runtime."""
    path = hosts.hermes_home() / "config.yaml"
    try:
        if not path.exists():
            return None
        if hosts.hermes_home() == Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes"):
            try:
                from hermes_cli.config import load_config
                data = load_config()
                if isinstance(data, dict):
                    return data
            except Exception:  # noqa: BLE001 - outside the Hermes runtime
                pass
        text = path.read_text("utf-8")
        try:
            from ruamel.yaml import YAML
            data = YAML(typ="safe").load(text)
        except ImportError:
            import yaml
            data = yaml.safe_load(text)
        return data if isinstance(data, dict) else None
    except Exception:  # noqa: BLE001 - no YAML reader or unreadable file: the item becomes a warning
        return None


def checks() -> list[tuple[str, str, str]]:
    """[(mark, item, detail)] in the order a problem usually propagates."""
    out: list[tuple[str, str, str]] = []
    add = lambda mark, item, detail="": out.append((mark, item, detail))  # noqa: E731
    rev = code_rev()

    # 1. installation and configuration
    link = hosts.hermes_home() / "plugins" / PLUGIN_ID
    project = Path(__file__).resolve().parent.parent / "hermes_plugin"
    if link.exists() and link.resolve() == project.resolve():
        add(OK, "plugin installed", f"{link} -> {project}")
    else:
        add(BAD, "plugin installed", f"{link} should point to {project}")
    cfg = _config()
    if cfg is None:
        add(WARN, "config.yaml", "could not read it; configuration items not checked")
    else:
        plugins = cfg.get("plugins") or {}
        enabled = PLUGIN_ID in (plugins.get("enabled") or []) and PLUGIN_ID not in (plugins.get("disabled") or [])
        add(OK if enabled else BAD, "plugin enabled", "" if enabled else "run: hermes plugins enable chatbridge")
        entry = ((plugins.get("entries") or {}).get(PLUGIN_ID) or {})
        inj = entry.get("allow_gateway_injection") is True
        add(OK if inj else BAD, "Hub in-process delivery permission",
            "" if inj else "missing plugins.entries.chatbridge.allow_gateway_injection: true (without it the Hub refuses delivery)")
        tools = (cfg.get("platform_toolsets") or {}).get("cli")
        if isinstance(tools, list) and TOOLSET not in tools:
            add(BAD, "tools enabled in chats", f"'{TOOLSET}' is not in platform_toolsets.cli")
        else:
            add(OK, "tools enabled in chats")
        if PLUGIN_ID in (cfg.get("mcp_servers") or {}):
            add(WARN, "old MCP server", "mcp_servers.chatbridge still registered: chats see duplicate tools "
                                        "(run: hermes mcp remove chatbridge)")
    policy = None
    try:
        policy = core.load_policy()
        add(OK, "policy", f"{len(policy['links'])} link(s), mode {policy['auth_mode']}")
    except core.BridgeError as exc:
        add(BAD, "policy", exc.message)

    # 2. backends
    live = {h["pid"]: h for h in hosts.live_hosts()}
    try:
        from .gateway import LiveGateway
        asyncio.run(asyncio.wait_for(LiveGateway().ping(), 15))
        gw_hosts = [h for h in live.values() if h.get("role") == "gateway"]
        if not gw_hosts:
            add(BAD, "gateway", "up, but WITHOUT the plugin loaded (run: chatbridge reload)")
        for h in gw_hosts:
            _host(add, "gateway", h, rev)
    except Exception as exc:  # noqa: BLE001
        add(BAD, "gateway", f"down or not responding ({type(exc).__name__}); messages wait in the queue until it is back")
    if policy is not None:
        try:
            from .gateway import LiveGateway
            from .inventory import known_ids
            inv = asyncio.run(asyncio.wait_for(LiveGateway().inventory(), 45))
            if not inv.warnings:  # with a partial inventory an existing chat would look deleted
                gone = core.orphan_links(policy, known_ids(inv.rows))
                add(WARN if gone else OK, "links to deleted chats",
                    f"{len(gone)} (run: chatbridge links --prune)" if gone else "none")
        except Exception:  # noqa: BLE001 - informational item: not checked without an inventory
            pass
    legacy = hosts.legacy_backends()
    if not legacy:
        add(OK, "Hub (hermes serve)", "not running; everything goes through the gateway")
    for backend in legacy:
        h = live.get(backend["pid"])
        if h is None:
            add(BAD, f"Hub pid {backend['pid']}", "running WITHOUT the plugin: no in-process delivery to the chats it opened "
                                                  "(run: chatbridge reload)")
        else:
            _host(add, f"Hub pid {backend['pid']}", h, rev)
            if h.get("inject_allowed") is False:
                add(BAD, f"Hub pid {backend['pid']}: in-process delivery", "Hermes denied the allow_gateway_injection permission")

    # 3. queue
    now = time.time()
    queue, sent = outbox.listing("queue"), outbox.listing("sent")
    waiting = [m for m in queue if m.get("state") == "awaiting_auth"]
    stuck = [m for m in queue if m.get("state") == "pending" and now - float(m.get("created") or now) > 300]
    silent = [m for m in sent if m.get("kind") == "message" and not m.get("turn_started") and not m.get("replied")
              and now - float((m.get("delivered") or {}).get("ts") or now) > 600]
    add(WARN if waiting else OK, "pending authorizations", f"{len(waiting)} message(s) waiting for you (chatbridge pending)" if waiting else "none")
    add(WARN if stuck else OK, "delivery queue",
        "; ".join(f"{m['id']} → “{m.get('to_title')}”: {(m.get('last_error') or {}).get('message') or 'no attempt yet'}" for m in stuck[:4])
        if stuck else f"{sum(1 for m in queue if m.get('state') == 'pending')} queued")
    add(WARN if silent else OK, "delivered with no turn started",
        "; ".join(f"{m['id']} → “{m.get('to_title')}”" for m in silent[:4]) + " (the destination may be busy in a long turn)"
        if silent else "none")
    if os.name == "nt":
        add(OK, "state folder permissions", "Windows NTFS (POSIX mode not applicable)")
    else:
        mode = os.stat(core.state_dir()).st_mode & 0o777 if core.state_dir().exists() else None
        add(OK if mode in (0o700, None) else WARN, "state folder permissions", "" if mode in (0o700, None) else f"{oct(mode)} (expected 0o700)")
    return out


def _host(add, name: str, h: dict, rev: str) -> None:
    if h.get("rev") != rev:
        add(BAD, name, f"plugin loaded with OLD code ({h.get('rev')} ≠ {rev}): run: chatbridge reload")
    else:
        add(OK, name, f"plugin loaded (pid {h['pid']}, code {rev})")
    if float(h.get("asker_missing") or 0) > float(h.get("asker_ok") or 0):
        add(WARN, f"{name}: authorization card", "unavailable on the last call (did Hermes change internally?). "
                                                 "Authorizations still work through /bridge and `chatbridge approve`.")
    if h.get("errors"):
        add(WARN, f"{name}: internal errors", f"{h['errors']} (last: {h.get('last_error')})")


def run(verbose: bool = False) -> bool:
    results = checks()
    for mark, item, detail in results:
        if verbose or mark != OK or detail:
            print(f"{mark} {item}" + (f": {detail}" if detail else ""))
        else:
            print(f"{mark} {item}")
    bad = sum(1 for mark, _, _ in results if mark == BAD)
    warn = sum(1 for mark, _, _ in results if mark == WARN)
    print()
    print("RESULT: " + ("bridge is healthy." if not bad and not warn else
                        f"{bad} problem(s) and {warn} warning(s)." if bad else f"working, with {warn} warning(s)."))
    return bad == 0
