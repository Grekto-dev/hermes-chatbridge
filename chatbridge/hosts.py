"""Who runs what: the live Hermes backends, and which of them each conversation is in.

A machine can run TWO backends over the same ``~/.hermes``:

- the **gateway** (``hermes gateway run``), owner of the canonical sessions (``local-…``) and of a durable queue;
- the **Hub** (``hermes serve``, legacy backend), which runs in its own process the chats its clients open,
  with each chat's queue held only in memory.

The chatbridge plugin is loaded in both. Each instance announces itself here (one file per process, with a
heartbeat), so the others know whether there is a Hub able to take an in-process delivery.

It also reads, ALWAYS read-only and metadata only (pid, session id, timestamps):

- ``runtime/active_sessions.json``: leases (which process holds which conversation);
- ``desktop/interrupted_turns.json``: the TURN IN PROGRESS marker the legacy backend writes when a turn
  starts and removes when it ends (``tui_gateway/turn_marker.py``). It is how we avoid running a turn
  through the gateway on a conversation the Hub is executing right now.
"""
from __future__ import annotations

import contextlib
import json
import os
import sys
import time
from pathlib import Path

from . import core

BEAT_S = 3.0          # heartbeat interval
FRESH_S = 15.0        # a heartbeat older than this = instance considered stopped


def hermes_home() -> Path:
    return Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes")


def hosts_dir() -> Path:
    return core.ensure_dir(core.state_dir() / "hosts")


_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_STILL_ACTIVE = 259
_ERROR_ACCESS_DENIED = 5


def _win_open_process(pid: int):
    import ctypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    k32.OpenProcess.restype = ctypes.c_void_p
    k32.CloseHandle.argtypes = [ctypes.c_void_p]
    k32.CloseHandle.restype = ctypes.c_int
    handle = k32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, 0, pid)
    return k32, handle, ctypes.get_last_error()


def pid_alive(pid) -> bool:
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        k32, handle, err = _win_open_process(pid)
        if not handle:
            return err == _ERROR_ACCESS_DENIED
        try:
            k32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32)]
            k32.GetExitCodeProcess.restype = ctypes.c_int
            code = ctypes.c_uint32()
            return bool(k32.GetExitCodeProcess(handle, ctypes.byref(code))) and code.value == _STILL_ACTIVE
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def proc_start(pid) -> float | None:
    """Process start time (OS ticks), so a recycled pid is not mistaken for the original."""
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return None
    if pid <= 0:
        return None
    if os.name == "nt":
        import ctypes

        class _FILETIME(ctypes.Structure):
            _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]

        k32, handle, _ = _win_open_process(pid)
        if not handle:
            return None
        try:
            k32.GetProcessTimes.argtypes = [ctypes.c_void_p] + [ctypes.POINTER(_FILETIME)] * 4
            k32.GetProcessTimes.restype = ctypes.c_int
            c, e, k, u = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
            if not k32.GetProcessTimes(handle, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return None
            return float((c.dwHighDateTime << 32) | c.dwLowDateTime)
        finally:
            k32.CloseHandle(handle)
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            return float(fh.read().rsplit(b")", 1)[1].split()[19])
    except (OSError, ValueError, IndexError):
        return None


def detect_role(ctx=None, argv: list[str] | None = None) -> str:
    """``hub`` | ``gateway`` | ``other`` (CLI, validation: no background worker).

    First checks what Hermes itself published in this process (which injection host exists); if an update
    renames that internal detail, falls back to the command line.
    """
    manager = getattr(ctx, "_manager", None)
    tui = getattr(manager, "has_tui_message_injector", None)
    gw = getattr(manager, "has_gateway_message_injector", None)
    if tui is True and gw is not True:
        return "hub"
    if gw is True:
        return "gateway"
    words = [str(a) for a in (sys.argv if argv is None else argv)]
    joined = " ".join(words)
    if "gateway run" in joined or (words[-2:] == ["gateway", "run"]):
        return "gateway"
    if any(w in ("serve", "dashboard") for w in words) and not any(w in ("--stop", "--status") for w in words):
        return "hub"
    return "other"


# ── announcement of plugin instances ─────────────────────────────────────────

def beat(role: str, **info) -> None:
    pid = os.getpid()
    core.write_json_atomic(hosts_dir() / f"{pid}.json",
                           {"pid": pid, "role": role, "start": proc_start(pid), "ts": time.time(), **info}, indent=None)


def retire() -> None:
    with contextlib.suppress(OSError):
        (hosts_dir() / f"{os.getpid()}.json").unlink()


def live_hosts(now: float | None = None, fresh_s: float = FRESH_S) -> list[dict]:
    """Live plugin instances (the process exists, is the one that announced itself and beat recently)."""
    now = time.time() if now is None else now
    out = []
    for path in hosts_dir().glob("*.json"):
        try:
            rec = json.loads(path.read_text("utf-8"))
        except (OSError, ValueError):
            continue
        pid = rec.get("pid")
        same = pid_alive(pid) and (rec.get("start") is None or proc_start(pid) == rec.get("start"))
        if not same:
            with contextlib.suppress(OSError):
                path.unlink()
            continue
        if now - float(rec.get("ts", 0)) <= fresh_s:
            out.append(rec)
    return out


def live_hubs(exclude_self: bool = True) -> list[dict]:
    me = os.getpid()
    return [h for h in live_hosts() if h.get("role") == "hub" and not (exclude_self and h.get("pid") == me)]


# ── read-only access to the Hermes runtime state ─────────────────────────────

def _read_json(path: Path):
    try:
        return json.loads(path.read_text("utf-8"))
    except (OSError, ValueError):
        return None


def read_leases(path: Path | None = None) -> dict[str, dict]:
    """{session_id: {pid, surface}} of the leases whose owner process is alive. Error => ``{}``."""
    explicit = os.environ.get("CHATBRIDGE_LEASES")
    p = Path(path) if path else Path(explicit) if explicit else hermes_home() / "runtime" / "active_sessions.json"
    data = _read_json(p)
    entries = data.get("entries", []) if isinstance(data, dict) else []
    out: dict[str, dict] = {}
    for e in entries if isinstance(entries, list) else []:
        if isinstance(e, dict) and e.get("session_id") and pid_alive(e.get("pid")):
            out[str(e["session_id"])] = {"pid": e.get("pid"), "surface": e.get("surface")}
    return out


def read_running_turns(path: Path | None = None) -> dict[str, dict]:
    """{session_id: {pid, started_at}} of the turns a legacy backend (Hub) is running NOW.

    Takes only pid and timestamp from the marker; the prompt text the file holds never leaves this function.
    """
    explicit = os.environ.get("CHATBRIDGE_TURN_MARKERS")
    p = Path(path) if path else Path(explicit) if explicit else hermes_home() / "desktop" / "interrupted_turns.json"
    data = _read_json(p)
    out: dict[str, dict] = {}
    for sid, entry in (data.items() if isinstance(data, dict) else ()):
        if not isinstance(entry, dict):
            continue
        pid = entry.get("writer_pid")
        if isinstance(pid, int) and pid_alive(pid):
            out[str(sid)] = {"pid": pid, "started_at": entry.get("started_at")}
    return out


def running_in_legacy_backend(keys: list[str], turns: dict | None = None) -> dict | None:
    """The turn-in-progress marker of any of the ``keys`` (conversation ids), or None."""
    turns = read_running_turns() if turns is None else turns
    return next((turns[k] for k in keys if k in turns), None)


def _legacy_backends_windows() -> list[dict]:
    import re
    import subprocess
    ps = (
        "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'hermes' } "
        "| Select-Object ProcessId, CommandLine | ConvertTo-Json -Compress"
    )
    try:
        proc = subprocess.run(
            ["powershell.exe", "-NoProfile", "-Command", ps],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=10,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        raw = proc.stdout.strip()
        if proc.returncode != 0 or not raw:
            return []
        data = json.loads(raw)
        if isinstance(data, dict):
            data = [data]
    except (OSError, ValueError, subprocess.SubprocessError):
        return []
    out = []
    pat = re.compile(r"(?:\bhermes(?:_cli\.main|\.exe|\.cmd)?\b)\s+(serve|dashboard)(?:\s|$)(.*)", re.IGNORECASE)
    for row in data:
        cmd = str(row.get("CommandLine") or "")
        m = pat.search(cmd)
        if not m:
            continue
        tail = m.group(1) + (" " + m.group(2) if m.group(2) else "")
        if any(flag in tail for flag in ("--stop", "--status")):
            continue
        with contextlib.suppress(TypeError, ValueError):
            out.append({"pid": int(row["ProcessId"]), "cmd": tail.strip()[:80]})
    return out


def legacy_backends() -> list[dict]:
    """The current user's ``hermes serve`` / ``hermes dashboard`` processes."""
    if os.name == "nt":
        return _legacy_backends_windows()
    out = []
    for entry in os.scandir("/proc"):
        if not entry.name.isdecimal():
            continue
        try:
            if entry.stat().st_uid != os.getuid():
                continue
            with open(f"/proc/{entry.name}/cmdline", "rb") as fh:
                words = [w.decode("utf-8", "replace") for w in fh.read().split(b"\0") if w]
        except OSError:
            continue
        # The Hermes launcher runs as `python3 -I -c "<bootstrap code>" <subcommand> ...`.
        booted = len(words) > 4 and words[1:3] == ["-I", "-c"] and "hermes" in words[3][:600]
        if not booted and not any(w.endswith("/hermes") for w in words[:2]):
            continue
        tail = words[4:] if booted else words[2:] if words[0].endswith(("python3", "python")) else words[1:]
        if tail and tail[0] in ("serve", "dashboard") and not any(w in ("--stop", "--status") for w in tail):
            out.append({"pid": int(entry.name), "cmd": " ".join(tail)[:80]})
    return out
