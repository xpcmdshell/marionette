from __future__ import annotations

import asyncio
import json
import math
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from uuid import uuid4

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from marionette.executors._process import _finish_cleanup
from marionette.executors.python_env import UV_PACKAGE, WORKER_PACKAGES
from marionette.executors.remote import RemoteError, RemoteUnauthorizedError
from marionette.wire import FrameDecoder, frame_header

if TYPE_CHECKING:
    import sprites

_STDERR_BYTES = 65536
_STDIN_CHUNK_BYTES = 32768


def _sdk():
    try:
        import sprites
    except ImportError as exc:
        raise ImportError(
            'SpritePython requires the optional SDK: pip install "marionette[sprites]"'
        ) from exc
    return sprites


async def _call(function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Keep synchronous SDK I/O off the event loop and settle it before cleanup."""
    task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Cancelling to_thread does not stop its request. A create or upload must
        # finish before deletion, or it could outlive cleanup of its session.
        await _finish_cleanup(task)
        raise


def _remaining_startup_time(deadline: float) -> float:
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise TimeoutError("Sprite startup deadline expired")
    return remaining


async def _call_before(
    deadline: float, function: Callable[..., Any], *args: Any, **kwargs: Any
) -> Any:
    # Deliver cancellation before submitting the next synchronous SDK request.
    await asyncio.sleep(0)
    async with asyncio.timeout(_remaining_startup_time(deadline)):
        return await _call(function, *args, **kwargs)


async def _destroy(client: sprites.SpritesClient, name: str) -> None:
    try:
        await _call(client.destroy_sprite, name)
    except _sdk().NotFoundError:
        return
    except Exception as exc:
        raise RemoteError(
            f"Sprite cleanup unconfirmed for {name}: {exc}. "
            "Check your Sprite account and destroy this Sprite if it remains."
        ) from exc


def _close_control_connection(sprite: sprites.Sprite) -> None:
    """Close an SDK control pool on the persistent loop that owns its sockets."""
    if not getattr(sprite.client, "control_mode", False):
        return
    from sprites.loop import get_existing_loop

    loop = get_existing_loop()
    if loop is None:
        return
    future = asyncio.run_coroutine_threadsafe(sprite.close_control_connection(), loop)
    future.result()


async def _reclaim(
    sprite: sprites.Sprite | None,
    client: sprites.SpritesClient,
    name: str,
    *,
    owns_client: bool,
) -> None:
    failures: list[tuple[str, BaseException]] = []
    if sprite is not None:
        try:
            await _call(_close_control_connection, sprite)
        except BaseException as exc:
            failures.append(("control connection cleanup", exc))
    try:
        await _destroy(client, name)
    except BaseException as exc:
        failures.append(("Sprite deletion", exc))
    if owns_client:
        try:
            await _call(client.close)
        except BaseException as exc:
            failures.append(("client cleanup", exc))
    if failures:
        details = "; ".join(
            f"{operation} failed ({type(exc).__name__}: {exc})" for operation, exc in failures
        )
        raise RemoteError(f"Sprite cleanup incomplete for {name}: {details}") from failures[0][1]


class _SpriteConnection:
    """Adapt Sprite's multiplexed exec stream to framed raw worker packets."""

    def __init__(
        self, sprite: sprites.Sprite, websocket: ClientConnection, *, owns_client: bool
    ) -> None:
        self._sprite = sprite
        self._websocket = websocket
        self._owns_client = owns_client
        self._decoder = FrameDecoder()
        self._diagnostics = bytearray()
        self._send_lock = asyncio.Lock()
        self._close_task: asyncio.Task[None] | None = None

    async def send(self, packet: bytes) -> None:
        async with self._send_lock:
            if self._close_task is not None:
                raise EOFError("Sprite worker connection is closed")
            try:
                await self._websocket.send(b"\x00" + frame_header(len(packet)))
                for offset in range(0, len(packet), _STDIN_CHUNK_BYTES):
                    if self._close_task is not None:
                        raise EOFError("Sprite worker connection is closed")
                    await self._websocket.send(
                        b"\x00" + packet[offset : offset + _STDIN_CHUNK_BYTES]
                    )
            except BaseException as exc:
                await _finish_cleanup(asyncio.create_task(self.close()))
                if isinstance(exc, ConnectionClosed):
                    raise EOFError("Sprite worker connection closed") from exc
                raise

    async def receive(self) -> bytes:
        while self._close_task is None:
            try:
                packet = self._decoder.pop()
            except ValueError as exc:
                raise RemoteError(f"Invalid Sprite worker frame: {exc}") from exc
            if packet is not None:
                return packet
            try:
                frame = await self._websocket.recv()
            except ConnectionClosed as exc:
                try:
                    self._decoder.eof()
                except EOFError as record_error:
                    raise EOFError(
                        f"Sprite worker {self._sprite.name} disconnected: {record_error}"
                    ) from exc
                raise EOFError(f"Sprite worker {self._sprite.name} disconnected") from exc
            if isinstance(frame, str):
                self._control(frame)
            elif frame:
                stream = frame[0]
                if stream == 1:
                    self._decoder.feed(frame[1:])
                    del frame
                elif stream == 2:
                    self._diagnostics.extend(frame[1:])
                    if len(self._diagnostics) > _STDERR_BYTES:
                        del self._diagnostics[:-_STDERR_BYTES]
                elif stream == 3:
                    self._exit(frame[1] if len(frame) > 1 else 0)
                else:
                    raise RemoteError(f"Unexpected Sprite output stream: {stream}")
        raise EOFError("Sprite worker connection is closed")

    def _control(self, frame: str) -> None:
        try:
            message = json.loads(frame)
        except ValueError as exc:
            raise RemoteError(f"Invalid Sprite control message: {exc}") from exc
        if not isinstance(message, dict):
            raise RemoteError("Sprite control message must be an object")
        if message.get("type") == "exit":
            self._exit(message.get("exit_code"))
        elif message.get("type") == "session_info" and message.get("tty"):
            raise RemoteError("Sprite worker unexpectedly allocated a terminal")
        elif message.get("type") == "error":
            error = message.get("error")
            detail = error.strip() if isinstance(error, str) else ""
            if not detail:
                detail = "no provider error details were supplied"
            raise RemoteError(f"Sprite worker {self._sprite.name} reported an error: {detail}")
        # Debug and port notifications are metadata, not guest protocol records.

    def _exit(self, code: object) -> None:
        details = self._diagnostics.decode(errors="replace")[-4000:]
        raise EOFError(f"Sprite worker {self._sprite.name} exited with code {code}: {details}")

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        try:
            try:
                await self._websocket.close()
            finally:
                # SDK setup commands may leave a per-Sprite control pool behind.
                # Its sockets belong to the SDK's persistent loop, so reclaim the
                # pool there before deleting the remote Sprite.
                await _reclaim(
                    self._sprite,
                    self._sprite.client,
                    self._sprite.name,
                    owns_client=self._owns_client,
                )
        finally:
            self._decoder.clear()
            self._diagnostics.clear()


async def _connect(sprite: sprites.Sprite, timeout: float) -> ClientConnection:
    base = urlsplit(sprite.client.base_url)
    if base.scheme not in {"http", "https"} or not base.netloc:
        raise ValueError("Sprite client base_url must be an HTTP or HTTPS URL")
    args = (
        "/tmp/marionette/venv/bin/python",
        "-u",
        "/tmp/marionette/executors/local_worker.py",
    )
    query = [("cmd", arg) for arg in args]
    query.extend([("path", args[0]), ("stdin", "true"), ("dir", "/tmp/marionette")])
    endpoint = urlunsplit(
        (
            "wss" if base.scheme == "https" else "ws",
            base.netloc,
            f"{base.path.rstrip('/')}/v1/sprites/{quote(sprite.name, safe='')}/exec",
            urlencode(query),
            "",
        )
    )
    try:
        return await connect(
            endpoint,
            additional_headers={"Authorization": f"Bearer {sprite.client.token}"},
            open_timeout=timeout,
            compression=None,
            max_size=None,
            max_queue=4,
            write_limit=_STDIN_CHUNK_BYTES,
            ping_interval=15,
            ping_timeout=45,
            # Sprites may hold exec open for seconds after EXIT. Match its SDK:
            # send CLOSE without waiting for the server's reciprocal frame.
            close_timeout=0,
        )
    except InvalidStatus as exc:
        if exc.response.status_code in {401, 403}:
            raise RemoteUnauthorizedError("Sprite worker authentication failed") from exc
        raise RemoteError(
            f"Unable to connect to Sprite worker: HTTP {exc.response.status_code}"
        ) from exc
    except (OSError, TimeoutError) as exc:
        raise RemoteError(f"Unable to connect to Sprite worker: {exc}") from exc


async def _prepare(sprite: sprites.Sprite, deadline: float) -> None:
    source = Path(__file__).resolve().parent
    filesystem = sprite.filesystem("/tmp/marionette")
    uploads = (
        ("guest.py", source.parent / "guest.py"),
        ("wire.py", source.parent / "wire.py"),
        ("executors/local_worker.py", source / "local_worker.py"),
        ("executors/native_stdio.py", source / "native_stdio.py"),
    )
    for destination, local_path in uploads:
        remote_path = filesystem / destination
        await _call_before(deadline, remote_path.write_bytes, local_path.read_bytes())

    bootstrap = "/tmp/marionette/bootstrap"
    # Fresh Sprites don't include uv. Install only its official distribution
    # into our private directory, leaving the provider Python environment alone.
    commands = (
        ("python", "-m", "pip", "install", "--target", bootstrap, UV_PACKAGE),
        (
            f"{bootstrap}/bin/uv",
            "venv",
            "--no-config",
            "--no-python-downloads",
            "--python",
            "python",
            "/tmp/marionette/venv",
        ),
        (
            f"{bootstrap}/bin/uv",
            "pip",
            "install",
            "--no-config",
            "--no-python-downloads",
            "--python",
            "/tmp/marionette/venv/bin/python",
            *WORKER_PACKAGES,
        ),
    )
    for args in commands:
        timeout = _remaining_startup_time(deadline)
        command = sprite.command(*args, timeout=timeout)
        await _call_before(deadline, command.run)


@dataclass(frozen=True, slots=True)
class SpritePython:
    """Native Python in one owned Sprite per session using ``marionette[sprites]``.

    Credentials come from ``token`` or SPRITE_TOKEN, or a borrowed SDK ``client``.
    Borrowed clients are never closed. Closing the session destroys its Sprite
    and guest filesystem. Guest networking is allowed; host capabilities remain
    in the Runtime. CLI authentication is not read automatically.
    """

    token: str | None = field(default=None, repr=False, compare=False)
    client: sprites.SpritesClient | None = field(default=None, repr=False, compare=False)
    startup_timeout: float = 120.0

    def __post_init__(self) -> None:
        if self.token is not None and self.client is not None:
            raise ValueError("Pass token or client, not both")
        if self.token is not None and not self.token.strip():
            raise ValueError("token must not be empty")
        if not math.isfinite(self.startup_timeout) or self.startup_timeout <= 0:
            raise ValueError("startup_timeout must be finite and positive")

    async def open(self) -> _SpriteConnection:
        sdk = _sdk()
        client = self.client
        owns_client = client is None
        if client is None:
            token = self.token if self.token is not None else os.environ.get("SPRITE_TOKEN")
            if not token or not token.strip():
                raise ValueError(
                    "SpritePython requires SPRITE_TOKEN, token=..., or a SpritesClient"
                )
            client = sdk.SpritesClient(token=token)
        name = f"marionette-{uuid4().hex}"
        deadline = asyncio.get_running_loop().time() + self.startup_timeout
        sprite = None
        try:
            sprite = await _call_before(deadline, client.create_sprite, name)
            await _prepare(sprite, deadline)
            remaining = _remaining_startup_time(deadline)
            async with asyncio.timeout(remaining):
                websocket = await _connect(sprite, remaining)
            return _SpriteConnection(sprite, websocket, owns_client=owns_client)
        except BaseException as opening_error:

            async def reclaim() -> None:
                await _reclaim(sprite, client, name, owns_client=owns_client)

            try:
                await _finish_cleanup(asyncio.create_task(reclaim()))
            except Exception as cleanup_error:
                raise RemoteError(
                    f"Sprite startup failed ({type(opening_error).__name__}: {opening_error}); "
                    f"{cleanup_error}"
                ) from opening_error
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "sprite-python",
            "transport": "sprite-websocket-messagepack",
            "enforced": {
                "files": "vm",
                "commands": "vm",
                "network": "allowed",
                "dependencies": "managed-venv",
            },
        }
