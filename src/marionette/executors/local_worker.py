"""Native worker process for :class:`marionette.executors.local.LocalPython`."""

from __future__ import annotations

import asyncio
import importlib.util
import io
import os
import socket
import sys
import threading
import uuid
from pathlib import Path
from typing import Any

_SOURCE_ROOT = Path(__file__).resolve().parents[1]


def _load_portable(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _SOURCE_ROOT / filename)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"shared {filename} source is unavailable")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_GUEST_MODULE = _load_portable("_marionette_portable_guest", "guest.py")
_WIRE_MODULE = _load_portable("_marionette_portable_wire", "wire.py")
Guest = _GUEST_MODULE.Guest
HostCallError = _GUEST_MODULE.HostCallError
CHUNK_BYTES = _WIRE_MODULE.CHUNK_BYTES
EncodeError = _WIRE_MODULE.EncodeError
FrameDecoder = _WIRE_MODULE.FrameDecoder
decode_message = _WIRE_MODULE.decode_message
encode_message = _WIRE_MODULE.encode_message
frame_header = _WIRE_MODULE.frame_header
prepare_result = _WIRE_MODULE.prepare_result
_CONTROL_STDIN = sys.stdin.buffer
_CONTROL_STDOUT = sys.stdout.buffer
_WRITE_LOCK = threading.Lock()
_PENDING_HOST_CALLS: dict[str, asyncio.Future[dict[str, Any]]] = {}
_COMMANDS: asyncio.Queue[dict[str, Any] | BaseException] = asyncio.Queue(maxsize=1)
_ATTEMPTED_INSTALLS: set[str] = set()


def _write(message: dict[str, Any]) -> None:
    with _WRITE_LOCK:
        payload = encode_message(message)
        for part in (frame_header(len(payload)), payload):
            with memoryview(part) as view:
                offset = 0
                while offset < len(view):
                    written = _CONTROL_STDOUT.write(view[offset : offset + CHUNK_BYTES])
                    if written is None or written <= 0:
                        raise EOFError("worker stdout stopped accepting bytes")
                    offset += written
        _CONTROL_STDOUT.flush()


def _read_chunk() -> bytes:
    read1 = getattr(_CONTROL_STDIN, "read1", None)
    if read1 is not None:
        return read1(CHUNK_BYTES)
    return _CONTROL_STDIN.read(CHUNK_BYTES)


async def _input_reader() -> None:
    """Read stdin exactly once and route host replies by RPC id."""
    decoder = FrameDecoder()
    try:
        while True:
            packet = decoder.pop()
            if packet is None:
                chunk = await asyncio.to_thread(_read_chunk)
                if not chunk:
                    decoder.eof()
                decoder.feed(chunk)
                continue
            message = decode_message(packet)
            del packet
            if message.get("type") == "host.result":
                request_id = str(message.get("id") or "")
                pending = _PENDING_HOST_CALLS.get(request_id)
                if pending is not None and not pending.done():
                    pending.set_result(message)
                del pending, message
                continue
            await _COMMANDS.put(message)
            del message
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        for pending in tuple(_PENDING_HOST_CALLS.values()):
            if not pending.done():
                pending.set_exception(exc)
        await _COMMANDS.put(exc)


async def _host_call(target: str, method: str, kwargs: dict[str, Any]) -> Any:
    request_id = f"rpc-{uuid.uuid4().hex}"
    result: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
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


def _is_virtual_environment() -> bool:
    return sys.prefix != sys.base_prefix or hasattr(sys, "real_prefix")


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
    if not _is_virtual_environment():
        return {
            "installed": [],
            "already_present": [],
            "failed": [package],
            "diagnostics": [
                {
                    "package": package,
                    "error": "package installation requires a virtual environment",
                }
            ],
        }
    import uv

    command = [
        uv.find_uv_bin(),
        "pip",
        "install",
        "--no-config",
        "--no-python-downloads",
        "--python",
        sys.executable,
        package,
    ]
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


def _execution_error(request_id: str, kind: str, message: str) -> dict[str, Any]:
    return {
        "type": "exec.result",
        "id": request_id,
        "status": "error",
        "value": None,
        "error": {"kind": kind, "message": message, "traceback": None},
    }


async def _serve(artifact_path: str) -> None:
    reader = asyncio.create_task(_input_reader())
    guest: Guest | None = None
    try:
        while True:
            command = await _COMMANDS.get()
            if isinstance(command, BaseException):
                if isinstance(command, EOFError):
                    return
                _write({"type": "error", "id": "worker", "message": str(command)})
                command = None
                continue
            message = command
            request_id = str(message.get("id") or "unknown")
            message_type = message.get("type")
            if message_type == "init":
                manifest = dict(message.get("manifest") or {})
                namespaces = set(manifest.get("namespaces") or ())
                guest = Guest(
                    manifest,
                    host_call=_host_call,
                    install_packages=_install_packages if "deps" in namespaces else None,
                    prepare_result=prepare_result,
                    emit=lambda _kind, _data: None,
                    artifact_path=artifact_path,
                    propagate_fatal_task_exceptions=True,
                )
                _write({"type": "ready", "id": request_id})
                command = message = manifest = None
                continue
            if message_type == "exec":
                if guest is None:
                    _write(_execution_error(request_id, "protocol", "worker is not initialized"))
                    command = message = None
                    continue
                guest._emit_callback = _emit_for(request_id)  # type: ignore[attr-defined]
                try:
                    result = await guest.execute(
                        str(message.get("code") or ""),
                        request_id=request_id,
                        output=(sys.stdout, sys.stderr),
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
                try:
                    _write({"type": "exec.result", "id": request_id, **result})
                except EncodeError as exc:
                    _write(_execution_error(request_id, "EncodeError", str(exc)))
                command = message = result = None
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
            command = message = None
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        for pending in list(_PENDING_HOST_CALLS.values()):
            if not pending.done():
                pending.cancel()


def main() -> None:
    global _CONTROL_STDIN, _CONTROL_STDOUT
    if len(sys.argv) == 5 and sys.argv[1] == "--guest":
        # Keep Python strings lossless, including lone surrogates. The supervisor
        # decodes this stream before encoding output events into worker packets.
        if isinstance(sys.stdout, io.TextIOWrapper):
            sys.stdout.reconfigure(encoding="utf-8", errors="surrogatepass")
        if isinstance(sys.stderr, io.TextIOWrapper):
            sys.stderr.reconfigure(encoding="utf-8", errors="surrogatepass")
        with socket.create_connection(("127.0.0.1", int(sys.argv[2]))) as connection:
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            connection.sendall((sys.argv[3] + "\n").encode("ascii"))
            with (
                connection.makefile("rb") as _CONTROL_STDIN,
                connection.makefile("wb") as _CONTROL_STDOUT,
            ):
                runner = asyncio.Runner()
                try:
                    runner.run(_serve(sys.argv[4]))
                except BaseException:
                    # Once the command loop escapes, the interpreter cannot be
                    # reused. Closing the runner here can wait indefinitely for
                    # the control reader blocked in the default executor.
                    os._exit(1)
                finally:
                    runner.close()
    else:
        supervisor = _load_portable("_marionette_native_stdio", "executors/native_stdio.py")
        raise SystemExit(
            supervisor.run(Path(__file__).resolve(), _WIRE_MODULE, args=(sys.argv[1],))
        )


if __name__ == "__main__":
    main()
