from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

from marionette.executors._process import _finish_cleanup, _terminate_process
from marionette.tool_config import ToolConfig
from marionette.wire import CHUNK_BYTES, FrameDecoder, frame_header


@runtime_checkable
class WorkerConnection(Protocol):
    """Transfer complete opaque packets, excluding transport framing.

    Session and worker endpoints own serialization. Implementations only frame
    and transfer bytes, preserving packet boundaries across concurrent sends.
    An interrupted frame must close the connection before send returns. Closing
    must not acquire the send lock, since it must unblock a stalled sender.
    """

    async def send(self, packet: bytes) -> None: ...

    async def receive(self) -> bytes: ...

    async def close(self) -> None: ...


@runtime_checkable
class Executor(Protocol):
    @property
    def startup_timeout(self) -> float: ...

    @property
    def tool_host(self) -> Literal["application", "executor", "remote"]: ...

    async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection: ...

    def capabilities(self) -> dict[str, Any]: ...


class SubprocessWorkerConnection:
    """Length-delimited raw packet connection around a subprocess.

    ``receive`` is the sole stdout reader. Runtime/Session owns one routing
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
        self._decoder = FrameDecoder()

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

    async def send(self, packet: bytes) -> None:
        if self._closed:
            raise EOFError("worker connection is closed")
        if self.process.stdin is None:
            raise EOFError("worker stdin is closed")
        async with self._send_lock:
            if self._closed or self.process.stdin is None:
                raise EOFError("worker connection is closed")
            try:
                self.process.stdin.write(frame_header(len(packet)))
                await self.process.stdin.drain()
                for offset in range(0, len(packet), CHUNK_BYTES):
                    self.process.stdin.write(packet[offset : offset + CHUNK_BYTES])
                    await self.process.stdin.drain()
            except BaseException:
                await _finish_cleanup(asyncio.create_task(self.close()))
                raise

    async def receive(self) -> bytes:
        if self._closed:
            raise EOFError("worker connection is closed")
        if self.process.stdout is None:
            raise EOFError("worker stdout is closed")
        while True:
            packet = self._decoder.pop()
            if packet is not None:
                return packet
            chunk = await self.process.stdout.read(CHUNK_BYTES)
            if chunk:
                self._decoder.feed(chunk)
                del chunk
                continue
            details = self._stderr_data.decode(errors="replace").strip()
            try:
                self._decoder.eof()
            except EOFError as exc:
                text = str(exc)
                if details:
                    text += f": {details[-4000:]}"
                raise EOFError(text) from None

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stderr_task.cancel()
        await asyncio.gather(self._stderr_task, return_exceptions=True)
        await _terminate_process(self.process, process_group=self._process_group)
        self._decoder.clear()
        for path in self._cleanup_paths:
            with contextlib.suppress(Exception):
                shutil.rmtree(path)


__all__ = ["Executor", "SubprocessWorkerConnection", "WorkerConnection"]
