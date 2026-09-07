from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from websockets.asyncio.client import ClientConnection, connect

from marionette.executors._process import _finish_cleanup
from marionette.executors.python_env import WORKER_PACKAGES
from marionette.executors.remote import RemoteError, RemoteWorkerConnection

_WORKER_PORT = 8765

_DIAGNOSTIC_BYTES = 64 * 1024
_DIAGNOSTIC_TIMEOUT = 2.0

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


async def _entrypoint_stderr(sandbox: Any, tail: bytearray) -> None:
    async for chunk in sandbox.stderr:
        encoded = chunk.encode(errors="replace")
        tail.extend(encoded[-_DIAGNOSTIC_BYTES:])
        if len(tail) > _DIAGNOSTIC_BYTES:
            del tail[: len(tail) - _DIAGNOSTIC_BYTES]


async def _transport_failure(sandbox: Any, error: EOFError | RemoteError) -> BaseException:
    sandbox_id = sandbox.object_id
    tail = bytearray()
    diagnostic_error_text = ""
    try:
        async with asyncio.timeout(_DIAGNOSTIC_TIMEOUT):
            await _entrypoint_stderr(sandbox, tail)
    except TimeoutError:
        diagnostic_error_text = "<entrypoint stderr retrieval timed out>"
    except Exception as diagnostic_error:
        details = f"{type(diagnostic_error).__name__}: {diagnostic_error}"
        diagnostic_error_text = f"<entrypoint stderr unavailable: {details[:512]}>"
    stderr = tail.decode(errors="replace").strip()
    if diagnostic_error_text:
        stderr = f"{stderr}\n{diagnostic_error_text}".strip()
    if not stderr:
        stderr = "<entrypoint stderr was empty>"

    message = (
        f"{error}\n"
        f"[Modal worker diagnostics; sandbox={sandbox_id}; "
        f"entrypoint stderr tail (at most {_DIAGNOSTIC_BYTES} bytes)]\n{stderr}"
    )
    if isinstance(error, EOFError):
        return EOFError(message)
    return RemoteError(message)


class _ModalConnection(RemoteWorkerConnection):
    """Use the shared WebSocket transport while owning the Modal sandbox."""

    def __init__(self, sandbox: Any, websocket: ClientConnection) -> None:
        super().__init__(websocket=websocket, _send_lock=asyncio.Lock())
        self._sandbox = sandbox
        self._close_task: asyncio.Task[None] | None = None

    async def receive(self) -> bytes:
        try:
            return await super().receive()
        except (EOFError, RemoteError) as error:
            raise await _transport_failure(self._sandbox, error) from error

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        try:
            await super().close()
        finally:
            await _terminate(self._sandbox)


@dataclass(frozen=True, slots=True)
class ModalPython:
    """A persistent Python interpreter in an owned, network-enabled Modal container."""

    app_name: str = "marionette"
    image: modal.Image | None = None
    client: modal.Client | None = field(default=None, repr=False, compare=False)
    cpu: float | tuple[float, float] = (1.0, 1.0)
    memory: int | tuple[int, int] = (1024, 1024)
    sandbox_timeout: int = 900
    startup_timeout: float = 300.0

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
        worker_packages = (*WORKER_PACKAGES, f"websockets=={version('websockets')}")
        package_args = " ".join(worker_packages)
        image = (
            image.uv_pip_install(*worker_packages)
            .run_commands(
                "uv venv --no-config --no-python-downloads --system-site-packages --python python /opt/marionette/venv",
                f"uv pip install --no-config --no-python-downloads --python /opt/marionette/venv/bin/python {package_args}",
            )
            .add_local_file(source.parent / "guest.py", "/opt/marionette/guest.py", copy=True)
            .add_local_file(source.parent / "wire.py", "/opt/marionette/wire.py", copy=True)
            .add_local_file(
                source / "local_worker.py", "/opt/marionette/executors/local_worker.py", copy=True
            )
            .add_local_file(
                source / "native_stdio.py", "/opt/marionette/executors/native_stdio.py", copy=True
            )
            .add_local_file(
                source / "websocket_worker.py",
                "/opt/marionette/executors/websocket_worker.py",
                copy=True,
            )
            .add_local_file(
                source / "_process.py", "/opt/marionette/executors/_process.py", copy=True
            )
            .workdir("/work")
        )
        worker_python = "/opt/marionette/venv/bin/python"
        health_check = (
            "import http.client\n"
            f"connection = http.client.HTTPConnection('127.0.0.1', {_WORKER_PORT}, timeout=1)\n"
            "connection.request('GET', '/health')\n"
            "assert connection.getresponse().status == 200\n"
            "connection.close()\n"
        )
        name = f"marionette-{uuid4().hex}"
        try:
            sandbox = await sdk.Sandbox.create.aio(
                worker_python,
                "-u",
                "/opt/marionette/executors/websocket_worker.py",
                "--port",
                str(_WORKER_PORT),
                app=app,
                name=name,
                image=image,
                cpu=self.cpu,
                memory=self.memory,
                timeout=self.sandbox_timeout,
                block_network=False,
                readiness_probe=sdk.Probe.with_exec(worker_python, "-c", health_check),
                client=self.client,
            )
        except sdk.exception.ImageBuildError:
            # Modal finishes image preparation before requesting a sandbox.
            raise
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
            await sandbox.wait_until_ready.aio(timeout=math.ceil(self.startup_timeout))
            credentials = await sandbox.create_connect_token.aio(port=_WORKER_PORT)
            endpoint = urlsplit(credentials.url)
            if endpoint.scheme != "https" or not endpoint.netloc:
                raise RemoteError("Modal returned an invalid secure worker endpoint")
            url = urlunsplit(("wss", endpoint.netloc, endpoint.path or "/", endpoint.query, ""))
            websocket = await connect(
                url,
                additional_headers={"Authorization": f"Bearer {credentials.token}"},
                open_timeout=self.startup_timeout,
                close_timeout=2.0,
                max_size=None,
                max_queue=4,
                compression=None,
            )
            return _ModalConnection(sandbox, websocket)
        except BaseException:
            await _finish_cleanup(asyncio.create_task(_terminate(sandbox)))
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "modal-python",
            "transport": "modal-websocket-messagepack",
            "enforced": {
                "files": "container",
                "commands": "container",
                "network": "allowed",
                "dependencies": "owned-managed-venv",
            },
        }
