from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import subprocess
import sys
import venv
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from marionette.artifacts import ArtifactStore
from marionette.boundary import BoundaryContext, BoundaryMiddleware, BoundaryRequest, BoundaryResult, call_boundary
from marionette.dependencies import DependencyManager
from marionette.results import ErrorInfo, RunEvent, RunResult
from marionette.sandbox import Sandbox
from marionette.tools import ToolContext, ToolRegistry, ToolRequest
from marionette.workflows import WorkflowLibrary


VenvMode = Literal["managed", "existing", "ephemeral", "none"]


@dataclass(frozen=True, slots=True)
class LocalSubprocessExecutor:
    workdir: Path | str
    venv: VenvMode = "managed"
    python: Path | str | None = None
    startup_timeout: float = 30.0

    async def open(
        self,
        *,
        session_id: str,
        sandbox: Sandbox,
        tool_registry: ToolRegistry,
        artifacts: ArtifactStore | None,
        workflows: WorkflowLibrary | None,
        deps: DependencyManager | None,
        boundary_middleware: tuple[BoundaryMiddleware, ...] = (),
    ) -> LocalSubprocessSession:
        del sandbox
        workdir = Path(self.workdir).resolve()
        workdir.mkdir(parents=True, exist_ok=True)
        python = await asyncio.to_thread(self._python_executable, workdir)
        process = await asyncio.create_subprocess_exec(
            str(python),
            "-m",
            "marionette.executors.local_worker",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=workdir,
            env=self._worker_env(),
        )
        session = LocalSubprocessSession(
            executor=self,
            workdir=workdir,
            python=python,
            process=process,
            session_id=session_id,
            tool_registry=tool_registry,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
            boundary_middleware=tuple(boundary_middleware),
            startup_timeout=self.startup_timeout,
        )
        try:
            await session.initialize()
        except Exception:
            await session.close()
            raise
        return session

    def capabilities(self, sandbox: Sandbox | None = None) -> dict[str, Any]:
        unsupported = []
        if sandbox is not None:
            if sandbox.files == "deny":
                unsupported.append("files.deny")
            if sandbox.network == "deny":
                unsupported.append("network.deny")
            if sandbox.commands == "deny":
                unsupported.append("commands.deny")
        dependencies = "managed-venv" if self.venv in {"managed", "ephemeral"} else self.venv
        return {
            "executor": "local-subprocess",
            "enforced": {
                "files": "policy-only",
                "network": "policy-only",
                "commands": "policy-only",
                "dependencies": dependencies,
            },
            "unsupported_policy": unsupported,
        }

    def _python_executable(self, workdir: Path) -> Path:
        if self.venv == "none":
            return Path(self.python or sys.executable)
        if self.venv == "existing":
            if self.python is None:
                raise ValueError("python must be provided when venv='existing'")
            return Path(self.python)
        venv_path = workdir / ".venv"
        if self.venv == "ephemeral" and venv_path.exists():
            shutil.rmtree(venv_path)
        python = _venv_python(venv_path)
        if not python.exists():
            self._create_venv(venv_path)
        return python

    def _create_venv(self, venv_path: Path) -> None:
        uv = shutil.which("uv")
        if uv is not None:
            subprocess.run([uv, "venv", "--python", sys.executable, str(venv_path)], check=True)
            return
        venv.EnvBuilder(with_pip=True).create(venv_path)

    def _worker_env(self) -> dict[str, str]:
        src_root = Path(__file__).resolve().parents[2]
        pythonpath = os.pathsep.join(filter(None, [str(src_root), os.environ.get("PYTHONPATH", "")]))
        return {**os.environ, "PYTHONUNBUFFERED": "1", "PYTHONPATH": pythonpath}


@dataclass(slots=True)
class LocalSubprocessSession:
    executor: LocalSubprocessExecutor
    workdir: Path
    python: Path
    process: asyncio.subprocess.Process
    session_id: str
    tool_registry: ToolRegistry
    artifacts: ArtifactStore | None
    workflows: WorkflowLibrary | None
    deps: DependencyManager | None
    boundary_middleware: tuple[BoundaryMiddleware, ...]
    startup_timeout: float
    _interrupt_generation: int = field(default=0, init=False)

    async def initialize(self) -> None:
        manifest = await self.tool_registry.manifest()
        if self.workflows is not None:
            manifest["workflows"] = self.workflows.list()
        response = await self.request({"type": "init", "manifest": manifest}, timeout=self.startup_timeout)
        if response.get("type") != "ready":
            raise RuntimeError(f"Local worker initialization failed: {response!r}")

    async def refresh_manifest(self) -> None:
        await self.initialize()

    async def sync_dependencies(self, packages: list[str], *, timeout: float | None) -> dict[str, Any]:
        response = await self.request(
            {"type": "deps.sync", "packages": packages},
            timeout=timeout or self.startup_timeout,
        )
        if response.get("type") != "deps.sync.result":
            raise RuntimeError(f"Unexpected dependency sync response: {response!r}")
        if response.get("error"):
            raise RuntimeError(str(response["error"]))
        return dict(response.get("value") or {})

    async def run(self, code: str, *, timeout: float | None) -> RunResult:
        try:
            response = await self.request({"type": "exec", "code": code}, timeout=timeout or self.startup_timeout)
        except TimeoutError as exc:
            await self._kill_process()
            await self._restart_process()
            return RunResult(
                status="timeout",
                error=ErrorInfo(kind="timeout", message=f"Execution timed out after {timeout} seconds"),
            )
        except asyncio.TimeoutError:
            await self._kill_process()
            await self._restart_process()
            return RunResult(
                status="timeout",
                error=ErrorInfo(kind="timeout", message=f"Execution timed out after {timeout} seconds"),
            )
        if response.get("type") != "exec.result":
            return RunResult(status="error", error=ErrorInfo(kind="protocol", message=f"Unexpected response: {response!r}"))
        if response.get("error"):
            return RunResult(
                status="error",
                value=response.get("value"),
                stdout=str(response.get("stdout", "")),
                stderr=str(response.get("stderr", "")),
                error=ErrorInfo(kind="execution", message=str(response["error"]), traceback=str(response["error"])),
            )
        return RunResult(
            status="ok",
            value=response.get("value"),
            stdout=str(response.get("stdout", "")),
            stderr=str(response.get("stderr", "")),
        )

    async def stream(self, code: str, *, timeout: float | None) -> AsyncIterator[RunEvent]:
        yield RunEvent(kind="run.started", data={"code": code, "timeout": timeout})
        event_queue: asyncio.Queue[RunEvent] = asyncio.Queue()
        interrupt_generation = self._interrupt_generation

        async def enqueue_event(message: dict[str, Any]) -> None:
            await event_queue.put(RunEvent(kind=str(message["kind"]), data=dict(message.get("data") or {})))

        request = asyncio.create_task(
            self.request(
                {"type": "exec", "code": code},
                timeout=timeout or self.startup_timeout,
                on_event=enqueue_event,
            )
        )
        while not request.done() or not event_queue.empty():
            if event_queue.empty():
                await asyncio.wait({request}, timeout=0.01)
                continue
            yield await event_queue.get()
        try:
            response = request.result()
        except (TimeoutError, asyncio.TimeoutError):
            await self._kill_process()
            await self._restart_process()
            yield RunEvent(
                kind="run.completed",
                data={
                    "status": "timeout",
                    "value": None,
                    "stdout": "",
                    "stderr": "",
                    "error": {
                        "kind": "timeout",
                        "message": f"Execution timed out after {timeout} seconds",
                        "traceback": None,
                    },
                },
            )
            return
        except RuntimeError:
            if self._interrupt_generation > interrupt_generation:
                yield RunEvent(
                    kind="run.completed",
                    data={
                        "status": "interrupted",
                        "value": None,
                        "stdout": "",
                        "stderr": "",
                        "error": {
                            "kind": "interrupted",
                            "message": "Execution interrupted",
                            "traceback": None,
                        },
                    },
                )
                return
            raise
        if response.get("type") != "exec.result":
            result = RunResult(
                status="error",
                error=ErrorInfo(kind="protocol", message=f"Unexpected response: {response!r}"),
            )
        elif response.get("error"):
            result = RunResult(
                status="error",
                value=response.get("value"),
                stdout=str(response.get("stdout", "")),
                stderr=str(response.get("stderr", "")),
                error=ErrorInfo(kind="execution", message=str(response["error"]), traceback=str(response["error"])),
            )
        else:
            result = RunResult(
                status="ok",
                value=response.get("value"),
                stdout=str(response.get("stdout", "")),
                stderr=str(response.get("stderr", "")),
            )
        yield result.completed_event()

    async def restart(self) -> None:
        await self._kill_process()
        await self._restart_process()

    async def interrupt(self) -> None:
        self._interrupt_generation += 1
        await self._kill_process()
        await self._restart_process()

    async def close(self) -> None:
        if self.process.returncode is not None:
            return
        try:
            await self.request({"type": "close"}, timeout=1.0)
        except Exception:
            pass
        await self._kill_process()

    async def request(
        self,
        payload: dict[str, Any],
        *,
        timeout: float | None,
        on_event: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        if self.process.stdin is None or self.process.stdout is None:
            raise RuntimeError("Local subprocess pipes are closed")
        request_id = str(payload.get("id") or uuid4())
        self.process.stdin.write((json.dumps(_encode_json({"id": request_id, **payload})) + "\n").encode())
        await self.process.stdin.drain()

        async def read_loop() -> dict[str, Any]:
            while True:
                line = await self.process.stdout.readline()
                if not line:
                    stderr = b""
                    if self.process.stderr is not None:
                        stderr = await self.process.stderr.read()
                    raise RuntimeError(f"Local worker exited: {stderr.decode(errors='replace')}")
                message = _decode_json(json.loads(line))
                if message.get("type") == "event":
                    if on_event is not None:
                        await on_event(message)
                    continue
                if message.get("type") == "host.call":
                    event_data = _host_call_event_data(message)
                    if on_event is not None:
                        await on_event(
                            {
                                "kind": f"{message.get('target')}.{message.get('method')}.started",
                                "data": event_data,
                            }
                        )
                    ok = await self._host_call(message)
                    if on_event is not None:
                        await on_event(
                            {
                                "kind": f"{message.get('target')}.{message.get('method')}.{'completed' if ok else 'failed'}",
                                "data": event_data,
                            }
                        )
                    continue
                if message.get("id") == request_id:
                    return message

        return await asyncio.wait_for(read_loop(), timeout=timeout)

    async def _host_call(self, message: dict[str, Any]) -> bool:
        if self.process.stdin is None:
            raise RuntimeError("Local subprocess stdin is closed")
        ok = True
        try:
            target = message.get("target")
            method = message.get("method")
            kwargs = dict(message.get("kwargs") or {})
            request = BoundaryRequest(
                target=str(target),
                method=str(method),
                arguments=kwargs,
                request_id=str(message["id"]),
            )
            context = BoundaryContext(caller="interpreter", session_id=self.session_id)
            value = (await call_boundary(self.boundary_middleware, request, context, self._dispatch_host_call)).value
            response = {"id": message["id"], "type": "host.result", "ok": True, "value": value}
        except Exception as exc:
            ok = False
            response = {
                "id": message.get("id", "unknown"),
                "type": "host.result",
                "ok": False,
                "error": {"kind": type(exc).__name__, "message": str(exc)},
            }
        self.process.stdin.write((json.dumps(_encode_json(response)) + "\n").encode())
        await self.process.stdin.drain()
        return ok

    async def _dispatch_host_call(self, request: BoundaryRequest, context: BoundaryContext) -> BoundaryResult:
        if request.target == "tools" and request.method == "call":
            value = await self.tool_registry.call(
                ToolRequest(
                    name=str(request.arguments["name"]),
                    arguments=dict(request.arguments.get("arguments") or {}),
                    request_id=request.request_id,
                ),
                ToolContext(caller=context.caller, session_id=context.session_id),
            )
            return BoundaryResult(value)
        if request.target == "artifacts":
            return BoundaryResult(self._artifact_call(request.method, request.arguments))
        if request.target == "workflows":
            return BoundaryResult(self._workflow_call(request.method, request.arguments))
        if request.target == "deps":
            return BoundaryResult(self._dependency_call(request.method, request.arguments))
        raise ValueError(f"Unsupported host call {request!r}")

    def _artifact_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.artifacts is None:
            raise RuntimeError("No artifact store configured")
        if method == "register":
            return self.artifacts.register(
                str(kwargs["name"]),
                data=kwargs.get("data"),
                description=str(kwargs.get("description") or ""),
                metadata=dict(kwargs.get("metadata") or {}),
            )
        if method == "save":
            return self.artifacts.save(
                str(kwargs["name"]),
                kwargs.get("data"),
                description=str(kwargs.get("description") or ""),
                metadata=dict(kwargs.get("metadata") or {}),
            )
        if method == "load":
            return self.artifacts.load(str(kwargs["name"]))
        if method == "list":
            return self.artifacts.list()
        if method == "search":
            from marionette.runtime import _search_artifacts

            return _search_artifacts(
                self.artifacts.list(),
                str(kwargs.get("query") or ""),
                prefix=str(kwargs["prefix"]) if kwargs.get("prefix") is not None else None,
                metadata=dict(kwargs.get("metadata") or {}),
                limit=int(kwargs["limit"]) if kwargs.get("limit") is not None else None,
            )
        if method == "get":
            return self.artifacts.get(str(kwargs["name"]))
        if method == "exists":
            return self.artifacts.exists(str(kwargs["name"]))
        if method == "delete":
            self.artifacts.delete(str(kwargs["name"]))
            return None
        if method == "export":
            name = str(kwargs["name"])
            metadata = self.artifacts.get(name)
            if metadata is None:
                raise FileNotFoundError(f"Artifact not found: {name}")
            return {**metadata, "data": self.artifacts.load(name)}
        if method == "import":
            record = dict(kwargs["record"])
            name = str(record["name"])
            if self.artifacts.exists(name) and not kwargs.get("overwrite"):
                raise FileExistsError(f"Artifact already exists: {name}")
            return self.artifacts.save(
                name,
                record.get("data"),
                description=str(record.get("description") or ""),
                metadata=dict(record.get("metadata") or {}),
            )
        raise ValueError(f"Unsupported artifact method: {method}")

    def _workflow_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.workflows is None:
            raise RuntimeError("No workflow library configured")
        if method == "create":
            return self.workflows.create(
                name=str(kwargs["name"]),
                source=str(kwargs["source"]),
                description=str(kwargs.get("description") or ""),
                tags=list(kwargs.get("tags") or ()),
            )
        if method == "update":
            return self.workflows.update(
                str(kwargs["name"]),
                source=str(kwargs["source"]) if kwargs.get("source") is not None else None,
                description=str(kwargs["description"]) if kwargs.get("description") is not None else None,
                tags=list(kwargs["tags"]) if kwargs.get("tags") is not None else None,
                expected_version=int(kwargs["expected_version"]) if kwargs.get("expected_version") is not None else None,
            )
        if method == "history":
            return self.workflows.history(str(kwargs["name"]))
        if method == "export":
            return self.workflows.export(
                str(kwargs["name"]),
                version=int(kwargs["version"]) if kwargs.get("version") is not None else None,
            )
        if method == "import":
            return self.workflows.import_workflow(
                dict(kwargs["record"]),
                overwrite=bool(kwargs.get("overwrite")),
            )
        if method == "search":
            return self.workflows.search(str(kwargs["query"]), limit=int(kwargs.get("limit") or 5))
        if method == "get":
            return self.workflows.get(str(kwargs["name"]))
        if method == "list":
            return self.workflows.list()
        if method == "delete":
            return self.workflows.delete(str(kwargs["name"]))
        raise ValueError(f"Unsupported workflow method: {method}")

    def _dependency_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.deps is None:
            if method == "list":
                return []
            raise RuntimeError("No dependency manager configured")
        if method == "list":
            return self.deps.list()
        if method == "status":
            return self.deps.status()
        if method == "add":
            return self.deps.add(str(kwargs["package"]))
        if method == "remove":
            removed = self.deps.remove(str(kwargs["package"]))
            return {
                "removed": [str(kwargs["package"])] if removed else [],
                "not_found": [] if removed else [str(kwargs["package"])],
                "failed": [],
                "removed_from_config": bool(removed),
            }
        raise ValueError(f"Unsupported dependency method: {method}")

    async def _kill_process(self) -> None:
        if self.process.returncode is not None:
            return
        self.process.terminate()
        try:
            await asyncio.wait_for(self.process.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            self.process.kill()
            await self.process.wait()

    async def _restart_process(self) -> None:
        self.process = await asyncio.create_subprocess_exec(
            str(self.python),
            "-m",
            "marionette.executors.local_worker",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=self.workdir,
            env=self.executor._worker_env(),
        )
        await self.initialize()


def _venv_python(venv_path: Path) -> Path:
    if sys.platform == "win32":
        return venv_path / "Scripts" / "python.exe"
    return venv_path / "bin" / "python"


def _encode_json(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"__marionette_bytes__": base64.b64encode(value).decode()}
    if isinstance(value, dict):
        return {key: _encode_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_encode_json(item) for item in value]
    if isinstance(value, tuple):
        return [_encode_json(item) for item in value]
    return value


def _decode_json(value: Any) -> Any:
    if isinstance(value, dict):
        if set(value) == {"__marionette_bytes__"}:
            return base64.b64decode(str(value["__marionette_bytes__"]))
        return {key: _decode_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decode_json(item) for item in value]
    return value


def _host_call_event_data(message: dict[str, Any]) -> dict[str, Any]:
    kwargs = dict(message.get("kwargs") or {})
    data = {"target": str(message.get("target")), "method": str(message.get("method"))}
    if message.get("target") == "tools" and "name" in kwargs:
        data["name"] = str(kwargs["name"])
    elif "name" in kwargs:
        data["name"] = str(kwargs["name"])
    elif "workflow_name" in kwargs:
        data["name"] = str(kwargs["workflow_name"])
    elif "package" in kwargs:
        data["name"] = str(kwargs["package"])
    return data
