from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import signal
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from marionette.guest import decode_wire, encode_wire


@runtime_checkable
class WorkerConnection(Protocol):
    async def send(self, message: dict[str, Any]) -> None: ...

    async def receive(self) -> dict[str, Any]: ...

    async def close(self) -> None: ...


@runtime_checkable
class Executor(Protocol):
    startup_timeout: float

    async def open(self) -> WorkerConnection: ...

    def capabilities(self) -> dict[str, Any]: ...


class SubprocessWorkerConnection:
    """JSON-lines WorkerConnection around a subprocess.

    ``receive`` is the sole stdout reader.  Runtime/Session owns one routing
    task, so host replies cannot be consumed by a competing request reader.
    """

    def __init__(
        self,
        process: asyncio.subprocess.Process,
        *,
        cleanup_paths: tuple[Path, ...] = (),
    ) -> None:
        self.process = process
        self._cleanup_paths = cleanup_paths
        self._process_group: int | None = None
        if os.name != "nt":
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                self._process_group = os.getpgid(process.pid)
        self._send_lock = asyncio.Lock()
        self._closed = False
        self._stderr_data = bytearray()
        self._stderr_task = asyncio.create_task(self._read_stderr())

    async def _read_stderr(self) -> None:
        if self.process.stderr is None:
            return
        try:
            while True:
                chunk = await self.process.stderr.read(4096)
                if not chunk:
                    return
                self._stderr_data.extend(chunk)
                if len(self._stderr_data) > 64 * 1024:
                    del self._stderr_data[: len(self._stderr_data) - 64 * 1024]
        except asyncio.CancelledError:
            raise
        except Exception:
            return

    async def send(self, message: dict[str, Any]) -> None:
        if self._closed:
            raise EOFError("worker connection is closed")
        if self.process.stdin is None:
            raise EOFError("worker stdin is closed")
        payload = (json.dumps(encode_wire(message), separators=(",", ":")) + "\n").encode("utf-8")
        async with self._send_lock:
            if self._closed or self.process.stdin is None:
                raise EOFError("worker connection is closed")
            self.process.stdin.write(payload)
            await self.process.stdin.drain()

    async def receive(self) -> dict[str, Any]:
        if self._closed:
            raise EOFError("worker connection is closed")
        if self.process.stdout is None:
            raise EOFError("worker stdout is closed")
        line = await self.process.stdout.readline()
        if not line:
            details = self._stderr_data.decode(errors="replace").strip()
            message = "worker exited before sending a message"
            if details:
                message += f": {details[-4000:]}"
            raise EOFError(message)
        try:
            parsed = json.loads(line)
            message = decode_wire(parsed)
        except Exception as exc:
            raise RuntimeError(f"invalid worker message: {exc}") from exc
        if not isinstance(message, dict):
            raise RuntimeError("worker message must be an object")
        return message

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stderr_task.cancel()
        await asyncio.gather(self._stderr_task, return_exceptions=True)
        await _terminate_process(self.process, process_group=self._process_group)
        for path in self._cleanup_paths:
            with contextlib.suppress(Exception):
                shutil.rmtree(path)


async def _terminate_process(
    process: asyncio.subprocess.Process,
    *,
    grace: float = 0.75,
    process_group: int | None = None,
) -> None:
    """Terminate a process tree with bounded escalation and reap its leader."""

    if process_group is None and os.name != "nt":
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            process_group = os.getpgid(process.pid)
    if process.returncode is not None:
        if process_group is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                os.killpg(process_group, signal.SIGKILL)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(process.wait(), timeout=grace)
        return

    if process_group is not None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(process_group, signal.SIGTERM)
    else:
        with contextlib.suppress(ProcessLookupError):
            process.terminate()
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(process.wait(), timeout=grace)

    # The leader can exit while a child ignores SIGTERM.  Escalate the saved
    # process group even after wait() reports the leader as reaped.
    if process_group is not None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(process_group, signal.SIGKILL)
    elif process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(process.wait(), timeout=grace)


__all__ = ["Executor", "SubprocessWorkerConnection", "WorkerConnection"]
