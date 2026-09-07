from __future__ import annotations

import asyncio
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from marionette.executors.remote import RemoteError
from marionette.guest import decode_wire, encode_wire

if TYPE_CHECKING:
    import modal


def _sdk():
    try:
        import modal
    except ImportError as exc:
        raise ImportError(
            'ModalPython requires the optional SDK: pip install "marionette[modal]"'
        ) from exc
    return modal


async def _finish_cleanup(task: asyncio.Task[None]) -> None:
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


async def _terminate(sandbox: Any) -> None:
    try:
        try:
            async with asyncio.timeout(60):
                await sandbox.terminate.aio(wait=True)
        finally:
            async with asyncio.timeout(10):
                await sandbox.detach.aio()
    except Exception as exc:
        raise RemoteError(
            f"Modal sandbox cleanup failed for {sandbox.object_id}; termination may be unconfirmed: {exc}"
        ) from exc


class _ModalConnection:
    def __init__(self, sandbox: Any, process: Any) -> None:
        self._sandbox = sandbox
        self._process = process
        self._stdout = aiter(process.stdout)
        self._buffer = ""
        self._diagnostics = ""
        self._send_lock = asyncio.Lock()
        self._close_task: asyncio.Task[None] | None = None
        self._stderr_task = asyncio.create_task(self._read_stderr())

    async def _read_stderr(self) -> None:
        try:
            async for chunk in self._process.stderr:
                self._diagnostics = (self._diagnostics + chunk)[-65536:]
        except Exception as exc:
            self._diagnostics = (self._diagnostics + str(exc))[-65536:]

    async def send(self, message: dict[str, Any]) -> None:
        async with self._send_lock:
            if self._close_task is not None:
                raise EOFError("Modal worker connection is closed")
            payload = (json.dumps(encode_wire(message), separators=(",", ":")) + "\n").encode()
            self._process.stdin.write(payload)
            await self._process.stdin.drain.aio()

    async def receive(self) -> dict[str, Any]:
        while "\n" not in self._buffer:
            if self._close_task is not None:
                raise EOFError("Modal worker connection is closed")
            try:
                chunk = await anext(self._stdout)
            except StopAsyncIteration:
                raise EOFError(
                    f"Modal worker {self._sandbox.object_id} exited: {self._diagnostics}"
                ) from None
            self._buffer += chunk
        line, _, self._buffer = self._buffer.partition("\n")
        try:
            message = decode_wire(json.loads(line))
        except (ValueError, TypeError) as exc:
            raise RemoteError(f"Invalid Modal worker message: {exc}") from exc
        if not isinstance(message, dict):
            raise RemoteError("Modal worker message must be an object")
        return message

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        self._stderr_task.cancel()
        await asyncio.gather(self._stderr_task, return_exceptions=True)
        await _terminate(self._sandbox)


@dataclass(frozen=True, slots=True)
class ModalPython:
    """One native Python worker per owned Modal CPU sandbox."""

    app_name: str = "marionette"
    image: modal.Image | None = None
    client: modal.Client | None = field(default=None, repr=False, compare=False)
    cpu: float | tuple[float, float] = (1.0, 1.0)
    memory: int | tuple[int, int] = (1024, 1024)
    sandbox_timeout: int = 900
    startup_timeout: float = 300.0
    block_network: bool = True

    def __post_init__(self) -> None:
        if not self.app_name.strip():
            raise ValueError("app_name must not be empty")
        if not math.isfinite(self.startup_timeout) or self.startup_timeout <= 0:
            raise ValueError("startup_timeout must be finite and positive")
        if not isinstance(self.sandbox_timeout, int) or not 1 <= self.sandbox_timeout <= 86400:
            raise ValueError("sandbox_timeout must be an integer between 1 and 86400 seconds")

    async def open(self) -> _ModalConnection:
        sdk = _sdk()
        app = await sdk.App.lookup.aio(self.app_name, create_if_missing=True, client=self.client)
        source = Path(__file__).resolve().parent
        image = (
            self.image if self.image is not None else sdk.Image.debian_slim(python_version="3.12")
        )
        image = (
            image.add_local_file(source.parent / "guest.py", "/opt/marionette/guest.py", copy=True)
            .add_local_file(
                source / "local_worker.py", "/opt/marionette/executors/local_worker.py", copy=True
            )
            .workdir("/work")
        )
        name = f"marionette-{uuid4().hex}"
        try:
            sandbox = await sdk.Sandbox.create.aio(
                app=app,
                name=name,
                image=image,
                cpu=self.cpu,
                memory=self.memory,
                timeout=self.sandbox_timeout,
                block_network=self.block_network,
                client=self.client,
            )
        except BaseException as opening_error:

            async def reclaim() -> None:
                async with asyncio.timeout(60):
                    allocated = await sdk.Sandbox.from_name.aio(
                        self.app_name, name, client=self.client
                    )
                await _terminate(allocated)

            try:
                await _finish_cleanup(asyncio.create_task(reclaim()))
            except Exception as cleanup_error:
                raise RemoteError(
                    f"Modal startup failed ({type(opening_error).__name__}: {opening_error}); "
                    f"cleanup unconfirmed for {self.app_name}/{name}: {cleanup_error}. "
                    f"Any accepted sandbox has a {self.sandbox_timeout}s maximum lifetime."
                ) from opening_error
            raise
        try:
            # Entrypoint stdout is a truncated log stream, not a lossless transport.
            process = await sandbox.exec.aio(
                "python",
                "-u",
                "/opt/marionette/executors/local_worker.py",
                timeout=self.sandbox_timeout,
                text=True,
            )
            return _ModalConnection(sandbox, process)
        except BaseException:
            await _finish_cleanup(asyncio.create_task(_terminate(sandbox)))
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "modal-python",
            "transport": "modal-stdio-json-lines",
            "enforced": {
                "files": "container",
                "commands": "container",
                "network": "blocked" if self.block_network else "allowed",
                "dependencies": "container-python",
            },
        }
