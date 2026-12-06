from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal
from urllib.parse import urlsplit, urlunsplit

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from marionette.executors._process import _finish_cleanup
from marionette.tool_config import ToolConfig
from marionette.wire import CHUNK_BYTES, FrameDecoder, frame_header


class RemoteError(RuntimeError):
    """Base error raised while opening or using a remote worker/runtime."""

    kind = "remote_error"


class RemoteUnauthorizedError(RemoteError):
    """The remote endpoint rejected the configured bearer token."""

    kind = "unauthorized"


@dataclass(frozen=True, slots=True)
class ContainerRunPlan:
    """The explicit container command used by ``marionette-satellite plan``."""

    image: str
    host: str = "127.0.0.1"
    container_port: int = 8080
    host_port: int = 8080
    auth_token: str | None = None
    storage_mount: Path | str | None = None
    memory: str | None = None
    cpus: float | None = None
    runtime: str = "docker"

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.host_port}"

    def argv(self) -> list[str]:
        argv = [
            self.runtime,
            "run",
            "--rm",
            "-p",
            f"{self.host}:{self.host_port}:{self.container_port}",
        ]
        if self.auth_token is not None:
            argv.extend(["-e", f"MARIONETTE_AUTH_TOKEN={self.auth_token}"])
        if self.storage_mount is not None:
            argv.extend(["-v", f"{Path(self.storage_mount)}:/marionette/storage"])
        if self.memory is not None:
            argv.extend(["--memory", self.memory])
        if self.cpus is not None:
            argv.extend(["--cpus", str(self.cpus)])
        argv.append(self.image)
        return argv


@dataclass(slots=True)
class RemoteWorkerConnection:
    """A worker connection backed by the satellite's raw WebSocket endpoint."""

    websocket: ClientConnection
    _send_lock: asyncio.Lock
    _closed: bool = False
    _decoder: FrameDecoder = field(default_factory=FrameDecoder)

    async def send(self, packet: bytes) -> None:
        if self._closed:
            raise EOFError("Remote worker connection is closed")
        async with self._send_lock:
            if self._closed:
                raise EOFError("Remote worker connection is closed")
            try:
                await self.websocket.send(frame_header(len(packet)))
                for offset in range(0, len(packet), CHUNK_BYTES):
                    await self.websocket.send(packet[offset : offset + CHUNK_BYTES])
            except BaseException as exc:
                await _finish_cleanup(asyncio.create_task(self.close()))
                if isinstance(exc, ConnectionClosed):
                    raise EOFError("Remote worker connection closed") from exc
                raise

    async def receive(self) -> bytes:
        if self._closed:
            raise EOFError("Remote worker connection is closed")
        while True:
            try:
                packet = self._decoder.pop()
            except ValueError as exc:
                raise RemoteError(f"Invalid worker frame: {exc}") from exc
            if packet is not None:
                return packet
            try:
                chunk = await self.websocket.recv()
            except ConnectionClosed as exc:
                self._closed = True
                try:
                    self._decoder.eof()
                except EOFError as record_error:
                    raise EOFError(f"Remote worker connection closed: {record_error}") from exc
                raise EOFError("Remote worker connection closed") from exc
            if not isinstance(chunk, bytes):
                raise RemoteError("Raw worker WebSocket requires binary messages")
            self._decoder.feed(chunk)
            del chunk

    async def close(self) -> None:
        self._decoder.clear()
        if self._closed:
            return
        self._closed = True
        try:
            await asyncio.wait_for(self.websocket.close(), timeout=2.0)
        except (asyncio.TimeoutError, ConnectionClosed, OSError):
            pass


@dataclass(frozen=True, slots=True)
class RemotePython:
    """Execute guest code through a satellite raw worker WebSocket."""

    tool_host: ClassVar[Literal["remote"]] = "remote"

    url: str
    token: str | None
    startup_timeout: float = 30.0

    def __post_init__(self) -> None:
        if not self.url:
            raise ValueError("RemotePython url is required")
        if not self.token:
            raise ValueError("RemotePython token is required")
        if self.startup_timeout <= 0:
            raise ValueError("startup_timeout must be positive")

    async def open(self, *, tools: ToolConfig | None = None) -> RemoteWorkerConnection:
        if tools is not None:
            raise ValueError("RemotePython tools must be configured on the satellite Runtime")
        endpoint = _worker_url(self.url)
        headers = {"Authorization": f"Bearer {self.token}"}
        try:
            websocket = await asyncio.wait_for(
                connect(
                    endpoint,
                    additional_headers=headers,
                    open_timeout=self.startup_timeout,
                    max_size=None,
                    max_queue=4,
                    write_limit=CHUNK_BYTES,
                    compression=None,
                ),
                timeout=self.startup_timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            status = getattr(exc, "response", None)
            status_code = getattr(status, "status_code", None)
            if status_code in {401, 403}:
                raise RemoteUnauthorizedError("Remote worker authentication failed") from exc
            raise RemoteError(f"Unable to connect to remote worker: {exc}") from exc
        return RemoteWorkerConnection(websocket=websocket, _send_lock=asyncio.Lock())

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "remote-python",
            "transport": "websocket",
            "auth": "bearer-token",
        }


def _worker_url(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https", "ws", "wss"}:
        raise ValueError("RemotePython url must use http(s) or ws(s)")
    scheme = "wss" if parsed.scheme in {"https", "wss"} else "ws"
    path = parsed.path.rstrip("/") + "/worker"
    return urlunsplit((scheme, parsed.netloc, path, parsed.query, parsed.fragment))
