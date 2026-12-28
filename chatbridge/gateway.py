"""Access to the local Hermes gateway (the same route the CLI and the desktop app use).

Uses ``hermes_cli.gateway_client``: authentication goes through your user's local socket,
without reading any token or cookie. Send flow:
``session.resume`` (attaches and, if needed, restores a conversation that is out of memory or ended) ->
``prompt.submit`` (appends to the gateway's DURABLE queue) -> disconnect; the turn runs in the gateway with
no client attached. A message to a busy chat waits its turn (no interruption), and resending with the same
``input_id`` returns the same admission, which is why ``input_id`` is the message id.

Inventory: see ``chatbridge.inventory`` (why ``session.list`` alone is not enough).
"""
from __future__ import annotations

import asyncio
import threading
import uuid
from typing import Any

from . import hosts, inventory
from .core import BridgeError
from .inventory import Inventory

_STORED_PAGES = 10  # 10 x 200 ended conversations; beyond that the feed is flagged as truncated


def run_sync(coro, timeout: float = 60.0) -> Any:
    """Run a coroutine to completion from synchronous code, even if the current thread already has an
    event loop (Hermes tool handlers and hooks run on assorted threads)."""
    box: dict = {}

    def runner():
        try:
            box["value"] = asyncio.run(asyncio.wait_for(coro, timeout))
        except BaseException as exc:  # noqa: BLE001 - handed back to the caller
            box["error"] = exc

    thread = threading.Thread(target=runner, name="chatbridge-rpc", daemon=True)
    thread.start()
    thread.join(timeout + 5)
    if thread.is_alive():
        raise BridgeError("gateway_timeout", "The gateway did not respond in time.")
    if "error" in box:
        raise box["error"]
    return box.get("value")


class LiveGateway:
    async def inventory(self) -> Inventory:
        warnings: list[str] = []
        live: list[dict] = []
        stored: list[dict] = []
        try:
            from hermes_cli.gateway_client import connect_gateway
            async with connect_gateway() as client:
                live = list((await client.rpc("session.list", limit=200)).get("sessions", []))
                try:
                    cursor = None
                    for _ in range(_STORED_PAGES):
                        params = {"scope": "stored", "limit": 200}
                        if cursor:
                            params["cursor"] = cursor
                        page = await client.rpc("session.list", **params)
                        stored += page.get("sessions", [])
                        cursor = page.get("next_cursor")
                        if not cursor:
                            break
                    else:
                        warnings.append("gateway 'stored' feed truncated")
                except Exception as exc:  # older gateway without scope=stored, etc.
                    warnings.append(f"gateway 'stored' feed unavailable ({exc})")
        except Exception as exc:  # gateway down or restarting: carry on with state.db only
            warnings.append(f"gateway unavailable right now ({type(exc).__name__}: {str(exc)[:120]})")
        persisted: list[dict] = []
        try:
            persisted = await asyncio.to_thread(inventory.read_state_db)
        except inventory.InventoryError as exc:
            warnings.append(str(exc))
        leases = await asyncio.to_thread(hosts.read_leases)
        turns = await asyncio.to_thread(hosts.read_running_turns)
        hub_pids = {h["pid"] for h in await asyncio.to_thread(hosts.live_hosts) if h.get("role") == "hub"}
        return Inventory(inventory.merge(live, stored, persisted, leases, turns, hub_pids), warnings)

    async def submit(self, session_id: str, text: str, input_id: str | None = None) -> dict:
        from hermes_cli.gateway_client import GatewayClientError, GatewayRPCError, connect_gateway
        try:
            async with connect_gateway() as client:
                try:
                    await client.rpc("session.resume", session_id=session_id)
                except GatewayRPCError as exc:
                    reason = str(exc)
                    if reason == "not_found":
                        raise BridgeError("session_not_found",
                                          "The gateway does not know this session (deleted or wrong id); nothing was sent.")
                    if reason == "runtime_coordination_required":
                        # A chat with a LEGACY id in use by a Hub client. The Hub backend (`hermes serve`) holds it,
                        # with a `surface: desktop` lease in runtime/active_sessions.json. The gateway only adopts it
                        # when nobody holds it; forcing that would create two writers on the same conversation,
                        # so the refusal is correct and nothing was sent.
                        raise BridgeError("held_by_desktop",
                                          "The chat exists, but it is in use by a Hub client (`hermes serve` backend, "
                                          "`desktop` lease) on a legacy runtime (old-format id), and the gateway only "
                                          "adopts it once that live session ends; nothing was sent.")
                    raise BridgeError("resume_refused",
                                      f"The session exists, but the gateway refused to open it ({reason}); nothing was sent.")
                try:
                    receipt = await client.rpc("prompt.submit", session_id=session_id,
                                               input_id=input_id or uuid.uuid4().hex, text=text)
                except GatewayRPCError as exc:
                    raise BridgeError("submit_refused", f"The gateway refused the message ({exc}); nothing was queued.")
        except BridgeError:
            raise
        except (GatewayClientError, OSError, asyncio.TimeoutError) as exc:
            # No answer from the gateway (down, restarting, connection dropped): the outcome is unknown only if the
            # submit had already gone out; since input_id is the message id, retrying is safe.
            raise BridgeError("gateway_unavailable", f"Gateway unavailable ({type(exc).__name__}: {str(exc)[:120]}).")
        return receipt or {}

    async def create(self, title: str, **options) -> dict:
        """Create a new chat in the gateway (canonical ``local-…`` id). The gateway reuses a session that already
        has the SAME title, so the caller checks ``message_count == 0`` before treating it as new."""
        from hermes_cli.gateway_client import GatewayClientError, GatewayRPCError, connect_gateway
        params = {k: v for k, v in options.items() if v not in (None, "", [])}
        try:
            async with connect_gateway() as client:
                snap = await client.rpc("session.create", request_id=uuid.uuid4().hex, source="cli",
                                        title=title, **params)
                sub = snap.get("subscription_id")
                if sub:  # do not stay as a spectator: the new chat runs on its own in the gateway
                    try:
                        await client.rpc("session.detach", session_id=snap["session_id"], subscription_id=sub)
                    except (GatewayRPCError, GatewayClientError):
                        pass
        except GatewayRPCError as exc:
            raise BridgeError("create_refused", f"The gateway refused to create the chat ({exc}).")
        except (GatewayClientError, OSError, asyncio.TimeoutError) as exc:
            raise BridgeError("gateway_unavailable", f"Gateway unavailable ({type(exc).__name__}: {str(exc)[:120]}).")
        return {"session_id": snap["session_id"], "message_count": int(snap.get("message_count") or 0)}

    async def ping(self) -> dict:
        from hermes_cli.gateway_client import connect_gateway
        async with connect_gateway() as client:
            return await client.rpc("runtime.describe")
