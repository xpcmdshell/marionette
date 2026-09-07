"""Native worker process for :class:`marionette.executors.local.LocalPython`."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

_GUEST_SPEC = importlib.util.spec_from_file_location(
    "_marionette_portable_guest",
    Path(__file__).resolve().parents[1] / "guest.py",
)
if _GUEST_SPEC is None or _GUEST_SPEC.loader is None:
    raise RuntimeError("shared guest source is unavailable")
_GUEST_MODULE = importlib.util.module_from_spec(_GUEST_SPEC)
sys.modules[_GUEST_SPEC.name] = _GUEST_MODULE
_GUEST_SPEC.loader.exec_module(_GUEST_MODULE)
Guest = _GUEST_MODULE.Guest
HostCallError = _GUEST_MODULE.HostCallError
decode_wire = _GUEST_MODULE.decode_wire
encode_wire = _GUEST_MODULE.encode_wire
_CONTROL_STDOUT = sys.stdout
_PENDING_HOST_CALLS: dict[str, asyncio.Future[dict[str, Any]]] = {}
_COMMANDS: asyncio.Queue[dict[str, Any] | BaseException] = asyncio.Queue()
_ATTEMPTED_INSTALLS: set[str] = set()


def _write(message: dict[str, Any]) -> None:
    _CONTROL_STDOUT.write(json.dumps(encode_wire(message), separators=(",", ":")) + "\n")
    _CONTROL_STDOUT.flush()


async def _read_stdin_line() -> str:
    line = await asyncio.to_thread(sys.stdin.readline)
    if not line:
        raise EOFError("host stdin closed")
    return line


async def _input_reader() -> None:
    """Read stdin exactly once and route host replies by RPC id."""

    try:
        while True:
            line = await _read_stdin_line()
            try:
                message = decode_wire(json.loads(line))
            except Exception as exc:
                await _COMMANDS.put(RuntimeError(f"invalid host message: {exc}"))
                continue
            if not isinstance(message, dict):
                await _COMMANDS.put(RuntimeError("host message must be an object"))
                continue
            if message.get("type") == "host.result":
                request_id = str(message.get("id") or "")
                pending = _PENDING_HOST_CALLS.get(request_id)
                if pending is not None and not pending.done():
                    pending.set_result(message)
                continue
            await _COMMANDS.put(message)
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        for pending in tuple(_PENDING_HOST_CALLS.values()):
            if not pending.done():
                pending.set_exception(exc)
        await _COMMANDS.put(exc)


async def _host_call(target: str, method: str, kwargs: dict[str, Any]) -> Any:
    request_id = f"rpc-{uuid.uuid4().hex}"
    loop = asyncio.get_running_loop()
    result: asyncio.Future[dict[str, Any]] = loop.create_future()
    _PENDING_HOST_CALLS[request_id] = result
    try:
        _write(
            {
                "type": "host.call",
                "id": request_id,
                "target": target,
                "method": method,
                "kwargs": kwargs,
            }
        )
        message = await result
    finally:
        _PENDING_HOST_CALLS.pop(request_id, None)
    if message.get("ok"):
        return message.get("value")
    error = dict(message.get("error") or {})
    raise HostCallError(
        str(error.get("kind") or "host_error"),
        str(error.get("message") or "host call failed"),
        error.get("traceback"),
    )


async def _install_package(spec: str) -> dict[str, Any]:
    package = str(spec).strip()
    if not package:
        return {
            "installed": [],
            "already_present": [],
            "failed": [package],
            "diagnostics": [{"package": package, "error": "empty package spec"}],
        }
    if package in _ATTEMPTED_INSTALLS:
        return {"installed": [], "already_present": [package], "failed": [], "diagnostics": []}
    uv = shutil.which("uv")
    command = (
        [uv, "pip", "install", "--python", sys.executable, package]
        if uv
        else [sys.executable, "-m", "pip", "install", package]
    )
    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    if process.returncode == 0:
        _ATTEMPTED_INSTALLS.add(package)
        return {"installed": [package], "already_present": [], "failed": [], "diagnostics": []}
    return {
        "installed": [],
        "already_present": [],
        "failed": [package],
        "diagnostics": [
            {
                "package": package,
                "command": command,
                "returncode": process.returncode,
                "stdout_tail": stdout.decode(errors="replace")[-4000:],
                "stderr_tail": stderr.decode(errors="replace")[-4000:],
            }
        ],
    }


async def _install_packages(packages: list[str]) -> dict[str, Any]:
    installed: list[str] = []
    already_present: list[str] = []
    failed: list[str] = []
    diagnostics: list[dict[str, Any]] = []
    for package in packages:
        result = await _install_package(package)
        installed.extend(result["installed"])
        already_present.extend(result["already_present"])
        failed.extend(result["failed"])
        diagnostics.extend(result.get("diagnostics", []))
    return {
        "installed": installed,
        "already_present": already_present,
        "failed": failed,
        "diagnostics": diagnostics,
    }


def _emit_for(request_id: str):
    def emit(kind: str, data: dict[str, Any]) -> None:
        _write({"type": "event", "id": request_id, "kind": kind, "data": data})

    return emit


async def _serve() -> None:
    reader = asyncio.create_task(_input_reader())
    guest: Guest | None = None
    try:
        while True:
            command = await _COMMANDS.get()
            if isinstance(command, BaseException):
                if isinstance(command, EOFError):
                    return
                _write({"type": "error", "id": "worker", "message": str(command)})
                continue
            message = command
            request_id = str(message.get("id") or "unknown")
            message_type = message.get("type")
            if message_type == "init":
                manifest = dict(message.get("manifest") or {})
                guest = Guest(
                    manifest,
                    host_call=_host_call,
                    install_packages=_install_packages,
                    emit=lambda _kind, _data: None,
                    artifact_path=os.path.join(os.getcwd(), ".marionette", "artifacts"),
                )
                _write({"type": "ready", "id": request_id})
                continue
            if message_type == "exec":
                if guest is None:
                    _write(
                        {
                            "type": "exec.result",
                            "id": request_id,
                            "status": "error",
                            "value": None,
                            "error": {
                                "kind": "protocol",
                                "message": "worker is not initialized",
                                "traceback": None,
                            },
                        }
                    )
                    continue
                # Bind the per-execution emitter without changing the shared
                # Guest implementation.  The host owns the execution task.
                guest._emit_callback = _emit_for(request_id)  # type: ignore[attr-defined]
                try:
                    result = await guest.execute(
                        str(message.get("code") or ""), request_id=request_id
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    result = {
                        "status": "error",
                        "value": None,
                        "error": {
                            "kind": type(exc).__name__,
                            "message": str(exc),
                            "traceback": None,
                        },
                    }
                _write({"type": "exec.result", "id": request_id, **result})
                continue
            if message_type == "close":
                return
            _write(
                {
                    "type": "error",
                    "id": request_id,
                    "message": f"unknown message type: {message_type}",
                }
            )
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        for pending in list(_PENDING_HOST_CALLS.values()):
            if not pending.done():
                pending.cancel()


if __name__ == "__main__":
    asyncio.run(_serve())
