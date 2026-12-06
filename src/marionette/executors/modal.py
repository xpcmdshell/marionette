from __future__ import annotations

import asyncio
import json
import math
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from websockets.asyncio.client import ClientConnection, connect

from marionette.executors._process import _finish_cleanup
from marionette.executors.host_assets import (
    bootstrap_config,
    require_portable_tools,
    stage_runtime_sources,
    stage_session_sources,
    tool_host_config,
    validate_env,
    validate_positive_int,
    validate_positive_timeout,
)
from marionette.executors.remote import RemoteError, RemoteWorkerConnection
from marionette.sandbox import Sandbox
from marionette.tool_config import ToolConfig

_WORKER_PORT = 8765
_GUEST_ROOT = "/opt/marionette"
_GUEST_PYTHON = f"{_GUEST_ROOT}/venv/bin/python"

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


def _stage_sources(
    target: Path, executor: ModalPython, tools: ToolConfig | None
) -> tuple[Path, Path]:
    """Stage base runtime assets separately from session files so Modal caches bootstrap."""
    runtime_dir = target / "runtime"
    session_dir = target / "session"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    session_dir.mkdir(parents=True, exist_ok=True)
    stage_runtime_sources(runtime_dir / "lib")
    bootstrap_path = runtime_dir / "bootstrap.json"
    bootstrap_path.write_text(
        json.dumps(bootstrap_config(_GUEST_ROOT, timeout=executor.startup_timeout)),
        encoding="utf-8",
    )
    bootstrap_path.chmod(0o600)

    stage_session_sources(session_dir, executor.workspace, tools)
    tool_host_path = session_dir / "tool-host.json"
    tool_host_path.write_text(
        json.dumps(
            tool_host_config(
                _GUEST_ROOT,
                sandbox=executor.sandbox,
                startup_timeout=executor.startup_timeout,
                tools=tools,
                env={},
            )
        ),
        encoding="utf-8",
    )
    tool_host_path.chmod(0o600)
    return runtime_dir, session_dir


@dataclass(frozen=True, slots=True)
class ModalPython:
    """Run Deno/Pyodide scripts and their explicit native tools in a Modal container."""

    tool_host: ClassVar[Literal["executor"]] = "executor"

    app_name: str = "marionette"
    image: modal.Image | None = None
    client: modal.Client | None = field(default=None, repr=False, compare=False)
    cpu: float | tuple[float, float] = (1.0, 1.0)
    memory: int | tuple[int, int] = (1024, 1024)
    sandbox_timeout: int = 900
    startup_timeout: float = 300.0
    sandbox: Sandbox = field(default_factory=Sandbox.locked)
    workspace: Path | str | None = None
    env: Mapping[str, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.app_name, str) or not self.app_name.strip():
            raise ValueError("app_name must not be empty")
        validate_positive_timeout(self.startup_timeout, "startup_timeout")
        validate_positive_int(self.sandbox_timeout, "sandbox_timeout", maximum=86400)
        if self.workspace is not None:
            object.__setattr__(self, "workspace", Path(self.workspace).expanduser().resolve())
        object.__setattr__(self, "env", validate_env(self.env))

    async def open(self, *, tools: ToolConfig | None = None) -> _ModalConnection:
        require_portable_tools(tools)
        sdk = _sdk()
        if self.workspace is not None and not Path(self.workspace).is_dir():
            raise ValueError(f"Backend source directory does not exist: {self.workspace}")
        app = await sdk.App.lookup.aio(self.app_name, create_if_missing=True, client=self.client)
        health_check = (
            "import http.client\n"
            f"connection = http.client.HTTPConnection('127.0.0.1', {_WORKER_PORT}, timeout=1)\n"
            "connection.request('GET', '/health')\n"
            "assert connection.getresponse().status == 200\n"
            "connection.close()\n"
        )
        name = f"marionette-{uuid4().hex}"
        with tempfile.TemporaryDirectory(prefix="marionette-modal-") as directory:
            staged = Path(directory)
            staging = asyncio.create_task(asyncio.to_thread(_stage_sources, staged, self, tools))
            await _finish_cleanup(staging)
            runtime_dir, session_dir = staging.result()
            image = (
                self.image
                if self.image is not None
                else sdk.Image.debian_slim(python_version="3.13")
            )
            # Layer static runtime bootstrap before session workspace and tool
            # definitions so Modal reuses the cached venv/Deno/Pyodide layer.
            image = (
                image.add_local_dir(runtime_dir, _GUEST_ROOT, copy=True)
                .run_commands(
                    f"python {_GUEST_ROOT}/lib/marionette/executors/host_bootstrap.py "
                    f"{_GUEST_ROOT}/bootstrap.json"
                )
                .add_local_dir(session_dir / "workspace", f"{_GUEST_ROOT}/workspace", copy=True)
                .add_local_file(
                    session_dir / "tool-host.json", f"{_GUEST_ROOT}/tool-host.json", copy=True
                )
            )
            definitions_dir = session_dir / "tool-definitions"
            if definitions_dir.is_dir():
                image = image.add_local_dir(
                    definitions_dir, f"{_GUEST_ROOT}/tool-definitions", copy=True
                )
            image = image.workdir(f"{_GUEST_ROOT}/workspace")

            async def create() -> Any:
                return await sdk.Sandbox.create.aio(
                    _GUEST_PYTHON,
                    "-u",
                    "-m",
                    "marionette.executors.websocket_worker",
                    "--port",
                    str(_WORKER_PORT),
                    f"{_GUEST_ROOT}/tool-host.json",
                    app=app,
                    name=name,
                    image=image,
                    cpu=self.cpu,
                    memory=self.memory,
                    timeout=self.sandbox_timeout,
                    block_network=False,
                    secrets=[sdk.Secret.from_dict(dict(self.env))] if self.env else [],
                    readiness_probe=sdk.Probe.with_exec(_GUEST_PYTHON, "-c", health_check),
                    client=self.client,
                )

            creation = asyncio.create_task(create())
            try:
                sandbox = await asyncio.shield(creation)
            except sdk.exception.ImageBuildError:
                # Modal finishes image preparation before requesting a sandbox.
                raise
            except BaseException as opening_error:
                creation.cancel()

                async def reclaim() -> None:
                    # SDK image uploads may still read the staged files while
                    # cancellation settles. Keep them alive and reclaim any
                    # sandbox accepted before the create response was lost.
                    try:
                        allocated = await creation
                    except sdk.exception.ImageBuildError:
                        return
                    except BaseException:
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
            "python_runtime": "pyodide",
            "tool_host": "executor",
            "fs": self.sandbox.fs,
            "enforced": {
                "files": "allow" if self.sandbox.fs == "real" else "deno",
                "commands": "allow" if self.sandbox.commands == "allow" else "deno",
                "network": "allow" if self.sandbox.network == "allow" else "deno",
                "container_network": "allowed",
                "dependencies": "pyodide",
            },
        }
