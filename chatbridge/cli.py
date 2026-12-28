"""``chatbridge`` CLI: the user manages the policy and the queue and checks the health of the bridge."""
from __future__ import annotations

import argparse
import asyncio
import sys
import time

from . import core, hosts, outbox
from .core import BridgeError
from .gateway import LiveGateway
from .inventory import known_ids
from .router import Router
from .service import ALWAYS, BOTH, DENY, ONCE, Bridge, describe


def _inv():
    inv = asyncio.run(LiveGateway().inventory())
    for w in inv.warnings:
        print(f"warning: partial inventory: {w}", file=sys.stderr)
    return inv


def _inventory():
    return _inv().rows


def _rows() -> list[dict]:
    return _inventory()


def _bridge() -> Bridge:
    gw = LiveGateway()
    return Bridge(gw, Router(gw, role="other"))


def _title_of(rows: list[dict], cid: str) -> str:
    r = next((r for r in rows if core.canon(r) == cid or core.row_id(r) == cid), None)
    return (r.get("title") or "(untitled)") if r else "(not found)"


def _pick(rows, q):
    return core.resolve_session(q, rows, aliases=core.load_policy().get("aliases"))


_STATE_MARK = {"running": "▶", "loaded": " ", "ended": "■", "offline": "○", "held": "⚠"}
_LEGEND = ("▶ turn in progress · (blank) in gateway memory · ○ not in gateway memory (restored on receipt) · "
           "■ ended (reopened on receipt) · ⚠ legacy id in use by a Hub backend without the plugin (the message waits in the queue)")


def cmd_list(a):
    rows = _rows()
    policy = core.load_policy()
    q = (a.query or "").casefold()
    shown = [r for r in rows if not q or q in (r.get("title") or "").casefold()]
    for r in shown[: a.limit]:
        mark = _STATE_MARK.get(r.get("state") or "", " ")
        alias = core.alias_of(policy, core.canon(r))
        via = "  [via Hub]" if r.get("via") == "hub" else ""
        print(f"{mark} {core.row_id(r)}  {r.get('title') or '(untitled)'}" + (f"  @{alias}" if alias else "")
              + f"  [{r.get('state')}, {r.get('message_count', 0)} msgs]{via}")
    if len(shown) > a.limit:
        print(f"... {len(shown) - a.limit} more (use -n or --query)")
    print("\n" + _LEGEND)


def cmd_links(a):
    inv = _inv()
    rows, known = inv.rows, known_ids(inv.rows)
    if getattr(a, "prune", False):
        if inv.warnings:  # without the whole inventory, a chat that exists would look deleted
            raise BridgeError("partial_inventory", "Partial inventory: cannot tell which chats were really deleted. "
                                                   "Nothing was removed; try again with the gateway up.")
        with core.edit_policy() as policy:
            gone = core.orphan_links(policy, known)
            for link in gone:
                core.remove_link(policy, link["from"], link["to"])
            dead = sorted(name for name, target in policy["aliases"].items() if target not in known)
            for name in dead:
                del policy["aliases"][name]
        for link in gone:
            print(f"removed: {link['from'][:22]}… -> {link['to'][:22]}…  (deleted chat)")
        for name in dead:
            print(f"removed: alias @{name} (deleted chat)")
        if not gone and not dead:
            print("Nothing to remove: every path and alias points to a chat that exists.")
        return
    policy = core.load_policy()
    orphans = [] if inv.warnings else core.orphan_links(policy, known)
    if not policy["links"]:
        print("No paths allowed.")
    for l in policy["links"]:
        print(f"{_title_of(rows, l['from'])}  ->  {_title_of(rows, l['to'])}    ({l['from'][:14]}… -> {l['to'][:14]}…)"
              + f"  [{l.get('by') or 'cli'}]" + (f"  # {l['note']}" if l.get("note") else "")
              + ("  ⚠ deleted chat" if l in orphans else ""))
    for name, target in sorted(policy["aliases"].items()):
        print(f"@{name} = {_title_of(rows, target)}  ({target[:14]}…)")
    if orphans:
        print(f"\n{len(orphans)} path(s) point to a chat that no longer exists: chatbridge links --prune")
    mode = ("ask: the first time for each pair, the user decides on a card" if policy["auth_mode"] == "ask"
            else "locked: only the user allows paths (/bridge or this CLI)")
    print(f"\nauthorization: {mode}")
    print(f"limits: {policy['max_hops']} hops · {policy['max_message_chars']} chars · "
          f"{policy['max_per_pair']}/pair and {policy['max_per_sender']}/sender per {policy['window_seconds']}s")
    print(f"policy: {core.policy_path()}")


def _pick_for_revoke(rows, query: str, policy: dict) -> str:
    """Like ``_pick``, but also accepts the id (or unique prefix) of a chat that was already deleted."""
    try:
        return core.canon(_pick(rows, query))
    except BridgeError:
        ids = {i for link in policy["links"] for i in (link["from"], link["to"])}
        hits = sorted(i for i in ids if i == query or (len(query) >= 8 and i.startswith(query)))
        if len(hits) == 1:
            return hits[0]
        raise


def _change(a, add: bool):
    rows = _rows()
    if add:
        src, dst = core.canon(_pick(rows, a.source)), core.canon(_pick(rows, a.destination))
    else:  # revoking must also work for a chat the user has already deleted
        policy = core.load_policy()
        src, dst = _pick_for_revoke(rows, a.source, policy), _pick_for_revoke(rows, a.destination, policy)
    pairs = [(src, dst)] + ([(dst, src)] if a.both else [])
    with core.edit_policy() as policy:
        for s, d in pairs:
            if add:
                done = core.add_link(policy, s, d, a.note or "", by="cli")
                print(("allowed" if done else "already allowed") + f": {_title_of(rows, s)} -> {_title_of(rows, d)}")
            else:
                done = core.remove_link(policy, s, d)
                print(("revoked" if done else "did not exist") + f": {_title_of(rows, s)} -> {_title_of(rows, d)}")
    if add:  # messages that were waiting for this path go out now
        bridge = _bridge()
        for s, d in pairs:
            if any(r["from"] == s and r["to"] == d for r in bridge.requests()):
                res = bridge.decide(s, d, ALWAYS, by="cli")
                print(f"  {len(res['released'])} waiting message(s) released for delivery")


def cmd_mode(a):
    with core.edit_policy() as policy:
        policy["auth_mode"] = a.mode
    print(f"authorization: {a.mode}")


def cmd_alias(a):
    if a.action == "list":
        rows = _rows()
        for name, target in sorted(core.load_policy()["aliases"].items()):
            print(f"@{name} = {_title_of(rows, target)}  ({target})")
        return
    if a.action == "rm":
        with core.edit_policy() as policy:
            print("removed" if policy["aliases"].pop((a.name or "").lstrip("@").casefold(), None) else "did not exist")
        return
    if not a.name or not a.chat:
        raise BridgeError("usage", "usage: chatbridge alias set NAME CHAT")
    target = core.canon(_pick(_rows(), a.chat))
    with core.edit_policy() as policy:
        core.set_alias(policy, a.name, target)
    print(f"@{a.name.lstrip('@').casefold()} = {target}")


def cmd_log(a):
    for e in core.read_ledger()[-a.n:]:
        ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e.get("ts", 0)))
        print(f"{ts}  {str(e.get('status')):<24} {e.get('from_title') or e.get('kind') or ''!r} -> "
              f"{e.get('to_title', '') or e.get('to', '')!r}  id={e.get('id', '-')} hop={e.get('hop', '-')} "
              f"chars={e.get('chars', '-')}" + (f" via={e['path']}" if e.get("path") else ""))


def cmd_pending(a):
    reqs = _bridge().requests()
    if not reqs:
        print("No pending authorizations.")
    for n, r in enumerate(reqs, 1):
        print(f"{n}. {r['from_title'] or r['from'][:18]}  ->  {r['to_title'] or r['to'][:18]}   ({len(r['messages'])} message(s))")
        for m in r["messages"][:3]:
            print(f"     {m['id']}: {m['preview']}")
    if reqs:
        print("\nchatbridge approve N [--both | --once]   ·   chatbridge deny N   (or /bridge in any chat)")


def _decide(a, decision: str):
    bridge = _bridge()
    reqs = bridge.requests()
    picked = reqs if a.n == "all" else None
    if picked is None:
        try:
            picked = [reqs[int(a.n) - 1]]
        except (ValueError, IndexError):
            raise BridgeError("usage", f"Invalid number; there are {len(reqs)} request(s). See `chatbridge pending`.")
    for r in picked:
        res = bridge.decide(r["from"], r["to"], decision, by="cli")
        print(f"{decision}: {r['from_title']} -> {r['to_title']}  "
              f"(released: {len(res['released'])}, discarded: {len(res['denied'])})")


def cmd_queue(a):
    now = time.time()
    shown = 0
    for bucket, label in (("queue", "QUEUED"), ("claimed", "IN DELIVERY"), ("sent", "DELIVERED"), ("dead", "CLOSED WITHOUT DELIVERY")):
        msgs = outbox.listing(bucket)
        if bucket in ("sent", "dead"):
            msgs = msgs[-a.n:]
        if not msgs:
            continue
        print(f"── {label} ({len(msgs)})")
        for m in msgs:
            d = describe(m, now)
            kind = {"message": "msg", "reply": "reply", "notice": "notice"}.get(m.get("kind"), "?")
            print(f"  {m['id']} [{kind}] {m.get('from_title') or m.get('from', '')[:14]!r} -> {m.get('to_title')!r}: "
                  f"{d['stage']}" + (f" (via {d['via']})" if d.get("via") else "") + f" · {d['age_s']}s ago")
            shown += 1
    if not shown:
        print("Queue is empty.")
    if a.flush:
        changed = Router(LiveGateway(), role="other").pump()
        print(f"\nretried now: {len(changed)} changed state " + str([(c['id'], c['state']) for c in changed]))


def cmd_reload(a):
    """Reload the plugin in the running backends (gateway and Hub) without restarting them."""
    official = "hermes plugins disable chatbridge && hermes plugins enable chatbridge"
    try:
        from hermes_cli.plugins_activation import activate_plugin_now
        res = activate_plugin_now("chatbridge", in_process=False)
    except Exception as exc:  # noqa: BLE001 - internal Hermes function: if it changes, use the official path
        raise BridgeError("reload_failed", f"Could not request the reload ({type(exc).__name__}: {exc}). Run: {official}")
    print("gateway: " + ("reloaded" if res.get("gateway_reloaded") else "did NOT respond"))
    if res.get("backend_error"):
        print(f"Hub: failed ({res['backend_error']})")
    from .plugin import code_rev
    want, deadline = code_rev(), time.time() + 12
    while time.time() < deadline:
        live = hosts.live_hosts()
        if live and all(h.get("rev") == want for h in live):
            break
        time.sleep(0.5)
    for h in hosts.live_hosts():
        print(f"{h['role']} pid {h['pid']}: code {h.get('rev')}" + ("" if h.get("rev") == want else f"  ≠ {want} (still old)"))
    if res.get("restart_required"):
        print(f"some backend did not reload; if it persists: {official}")


def cmd_doctor(a):
    from .doctor import run
    sys.exit(0 if run(verbose=a.verbose) else 1)


def main(argv=None):
    p = argparse.ArgumentParser(prog="chatbridge", description="Messaging between Hermes chats (administration).")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("list", help="list Hermes conversations (gateway + state.db)"); s.add_argument("-n", "--limit", type=int, default=30); s.add_argument("-q", "--query", default=""); s.set_defaults(fn=cmd_list)
    s = sub.add_parser("links", help="show allowed paths, aliases and limits"); s.add_argument("--prune", action="store_true", help="remove paths and aliases of chats that were deleted"); s.set_defaults(fn=cmd_links)
    for name, add in (("allow", True), ("revoke", False)):
        s = sub.add_parser(name, help=("allow" if add else "revoke") + " SOURCE -> DESTINATION")
        s.add_argument("source"); s.add_argument("destination")
        s.add_argument("--both", action="store_true", help="also applies in the opposite direction")
        if add:
            s.add_argument("--note", default="")
        s.set_defaults(fn=lambda a, add=add: _change(a, add))
    s = sub.add_parser("pending", help="authorizations agents asked for that you have not decided yet"); s.set_defaults(fn=cmd_pending)
    s = sub.add_parser("approve", help="approve request N (or 'all')"); s.add_argument("n")
    g = s.add_mutually_exclusive_group(); g.add_argument("--both", action="store_true", help="allow both directions"); g.add_argument("--once", action="store_true", help="only the messages that are waiting")
    s.set_defaults(fn=lambda a: _decide(a, BOTH if a.both else ONCE if a.once else ALWAYS))
    s = sub.add_parser("deny", help="deny request N (or 'all') and discard the messages"); s.add_argument("n"); s.set_defaults(fn=lambda a: _decide(a, DENY))
    s = sub.add_parser("queue", help="queued, delivered and closed messages"); s.add_argument("-n", type=int, default=10); s.add_argument("--flush", action="store_true", help="try to deliver what is queued right now"); s.set_defaults(fn=cmd_queue)
    s = sub.add_parser("mode", help="ask (card the first time for each pair) or locked (only you allow)"); s.add_argument("mode", choices=core.AUTH_MODES); s.set_defaults(fn=cmd_mode)
    s = sub.add_parser("alias", help="stable aliases: alias set NAME CHAT · alias rm NAME · alias list"); s.add_argument("action", choices=("set", "rm", "list")); s.add_argument("name", nargs="?"); s.add_argument("chat", nargs="?"); s.set_defaults(fn=cmd_alias)
    s = sub.add_parser("log", help="latest sends and refusals"); s.add_argument("-n", type=int, default=20); s.set_defaults(fn=cmd_log)
    s = sub.add_parser("reload", help="reload the plugin in the gateway and the Hub (after updating the code)"); s.set_defaults(fn=cmd_reload)
    s = sub.add_parser("doctor", help="check that the bridge is whole (plugin in both backends, permissions, queue)"); s.add_argument("-v", "--verbose", action="store_true"); s.set_defaults(fn=cmd_doctor)
    a = p.parse_args(argv)
    try:
        a.fn(a)
    except BridgeError as exc:
        print(f"error: {exc.message}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()


__all__ = ["main", "hosts"]
