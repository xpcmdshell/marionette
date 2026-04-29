from __future__ import annotations

import inspect
import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from marionette.boundary import BoundaryContext, BoundaryMiddleware, BoundaryRequest, BoundaryResult, call_boundary
from marionette.results import ErrorInfo, RunEvent, RunResult, collect_events
from marionette.sandbox import Sandbox
from marionette.artifacts import ArtifactStore
from marionette.dependencies import DependencyManager
from marionette.storage import FileStorage, Storage
from marionette.tools import ToolProvider, ToolRegistry, ToolMiddleware, load_tool_providers
from marionette.workflows import WorkflowLibrary

if TYPE_CHECKING:
    from marionette.agent_tool import CodeExecutionTool


class CodeRuntime:
    def __init__(
        self,
        *,
        executor: Any,
        sandbox: Sandbox | None = None,
        tools: list[ToolProvider] | tuple[ToolProvider, ...] = (),
        middleware: list[ToolMiddleware] | tuple[ToolMiddleware, ...] = (),
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | None = None,
        storage: Storage | None = None,
        default_timeout: float | None = None,
        sync_deps_on_start: bool = False,
        boundary_middleware: list[BoundaryMiddleware] | tuple[BoundaryMiddleware, ...] = (),
    ) -> None:
        self.executor = executor
        self.sandbox = sandbox or Sandbox.locked()
        self.tool_registry = ToolRegistry(tools, middleware)
        self.storage = storage
        self.artifacts = artifacts if artifacts is not None else storage.artifact_store() if storage is not None else None
        self.workflows = workflows if workflows is not None else storage.workflow_library() if storage is not None else None
        self.deps = deps if deps is not None else storage.dependency_manager() if storage is not None else None
        self.default_timeout = default_timeout
        self.sync_deps_on_start = sync_deps_on_start
        self.boundary_middleware = tuple(boundary_middleware)
        self.session_id = f"session-{uuid4()}"
        self._session: Any | None = None

    @classmethod
    def from_base(
        cls,
        base: str | Path,
        *,
        venv: str = "managed",
        python: str | Path | None = None,
        workdir: str | Path | None = None,
        startup_timeout: float = 30.0,
        timeout: float | None = None,
        allow_runtime_deps: bool = True,
        sync_deps_on_start: bool = False,
        workspace_id: str = "default",
        sandbox: Sandbox | None = None,
        tools: list[ToolProvider] | tuple[ToolProvider, ...] = (),
        middleware: list[ToolMiddleware] | tuple[ToolMiddleware, ...] = (),
        boundary_middleware: list[BoundaryMiddleware] | tuple[BoundaryMiddleware, ...] = (),
        storage: Storage | None = None,
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | None = None,
    ) -> Self:
        return cls.local(
            base,
            venv=venv,
            python=python,
            workdir=workdir,
            startup_timeout=startup_timeout,
            timeout=timeout,
            allow_runtime_deps=allow_runtime_deps,
            sync_deps_on_start=sync_deps_on_start,
            workspace_id=workspace_id,
            sandbox=sandbox,
            tools=tools,
            middleware=middleware,
            boundary_middleware=boundary_middleware,
            storage=storage,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
        )

    @classmethod
    def local(
        cls,
        base: str | Path,
        *,
        venv: str = "managed",
        python: str | Path | None = None,
        workdir: str | Path | None = None,
        startup_timeout: float = 30.0,
        timeout: float | None = None,
        allow_runtime_deps: bool = True,
        sync_deps_on_start: bool = False,
        workspace_id: str = "default",
        sandbox: Sandbox | None = None,
        tools: list[ToolProvider] | tuple[ToolProvider, ...] = (),
        middleware: list[ToolMiddleware] | tuple[ToolMiddleware, ...] = (),
        boundary_middleware: list[BoundaryMiddleware] | tuple[BoundaryMiddleware, ...] = (),
        storage: Storage | None = None,
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | None = None,
        executor: Any | None = None,
    ) -> Self:
        from marionette.executors.local import LocalSubprocessExecutor

        base_path = Path(base).expanduser().resolve()
        base_path.mkdir(parents=True, exist_ok=True)
        (base_path / "tools").mkdir(parents=True, exist_ok=True)
        runtime_storage = storage or FileStorage(
            base_path,
            workspace_id=workspace_id,
            allow_runtime_deps=allow_runtime_deps,
            layout="flat" if workspace_id == "default" else "workspace",
        )
        discovered_tools = load_tool_providers(base_path / "tools")
        runtime_executor = executor or LocalSubprocessExecutor(
            workdir=workdir or base_path / "work",
            venv=venv,
            python=python,
            startup_timeout=startup_timeout,
        )
        return cls(
            executor=runtime_executor,
            sandbox=sandbox,
            tools=(*discovered_tools, *tools),
            middleware=middleware,
            boundary_middleware=boundary_middleware,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
            storage=runtime_storage,
            default_timeout=timeout,
            sync_deps_on_start=sync_deps_on_start,
        )

    @classmethod
    def sandboxed(
        cls,
        base: str | Path,
        *,
        deno_executable: str = "deno",
        deno_dir: str | Path | None = None,
        timeout: float | None = None,
        startup_timeout: float = 120.0,
        allow_runtime_deps: bool = True,
        sync_deps_on_start: bool = False,
        workspace_id: str = "default",
        sandbox: Sandbox | None = None,
        tools: list[ToolProvider] | tuple[ToolProvider, ...] = (),
        middleware: list[ToolMiddleware] | tuple[ToolMiddleware, ...] = (),
        boundary_middleware: list[BoundaryMiddleware] | tuple[BoundaryMiddleware, ...] = (),
        storage: Storage | None = None,
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | None = None,
    ) -> Self:
        from marionette.executors.deno import DenoPyodideExecutor

        base_path = Path(base).expanduser().resolve()
        base_path.mkdir(parents=True, exist_ok=True)
        (base_path / "tools").mkdir(parents=True, exist_ok=True)
        runtime_storage = storage or FileStorage(
            base_path,
            workspace_id=workspace_id,
            allow_runtime_deps=allow_runtime_deps,
            layout="flat" if workspace_id == "default" else "workspace",
        )
        discovered_tools = load_tool_providers(base_path / "tools")
        runtime_executor = DenoPyodideExecutor(
            deno_executable=deno_executable,
            deno_dir=Path(deno_dir).expanduser().resolve() if deno_dir is not None else base_path / ".deno",
            startup_timeout=startup_timeout,
        )
        return cls(
            executor=runtime_executor,
            sandbox=sandbox or Sandbox.locked(),
            tools=(*discovered_tools, *tools),
            middleware=middleware,
            boundary_middleware=boundary_middleware,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
            storage=runtime_storage,
            default_timeout=timeout,
            sync_deps_on_start=sync_deps_on_start,
        )

    @classmethod
    def remote(
        cls,
        base_url: str,
        *,
        auth_token: str | None = None,
        request_timeout: float = 30.0,
        timeout: float | None = None,
        sandbox: Sandbox | None = None,
        executor: Any | None = None,
        tools: list[ToolProvider] | tuple[ToolProvider, ...] = (),
        middleware: list[ToolMiddleware] | tuple[ToolMiddleware, ...] = (),
        boundary_middleware: list[BoundaryMiddleware] | tuple[BoundaryMiddleware, ...] = (),
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | None = None,
        storage: Storage | None = None,
        sync_deps_on_start: bool = False,
    ) -> Self:
        from marionette.executors.remote import RemoteSatelliteExecutor

        return cls(
            executor=executor
            or RemoteSatelliteExecutor(base_url=base_url, auth_token=auth_token, request_timeout=request_timeout),
            sandbox=sandbox,
            tools=tools,
            middleware=middleware,
            boundary_middleware=boundary_middleware,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
            storage=storage,
            default_timeout=timeout,
            sync_deps_on_start=sync_deps_on_start,
        )

    @property
    def is_running(self) -> bool:
        return self._session is not None

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def start(self) -> Self:
        if self._session is None:
            open_kwargs = {
                "session_id": self.session_id,
                "sandbox": self.sandbox,
                "tool_registry": self.tool_registry,
                "artifacts": self.artifacts,
                "workflows": self.workflows,
                "deps": self.deps,
            }
            if "boundary_middleware" in inspect.signature(self.executor.open).parameters:
                open_kwargs["boundary_middleware"] = self.boundary_middleware
            self._session = await self.executor.open(
                **open_kwargs,
            )
            if self.sync_deps_on_start and self.deps is not None:
                try:
                    result = await self.run("await deps.sync()", timeout=self.default_timeout)
                    if result.status != "ok":
                        message = result.error.message if result.error is not None else "dependency sync failed"
                        raise RuntimeError(message)
                except Exception:
                    await self._session.close()
                    self._session = None
                    raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc_type, exc, traceback
        await self.close()

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        timeout = self.default_timeout if timeout is None else timeout
        return collect_events([event async for event in self.stream(code, timeout=timeout)])

    async def stream(self, code: str, *, timeout: float | None = None) -> AsyncIterator[RunEvent]:
        if self.boundary_middleware:
            async for event in self._stream_with_boundary(code, timeout=timeout):
                yield event
            return

        async for event in self._stream_unchecked(code, timeout=timeout):
            yield event

    async def _stream_with_boundary(self, code: str, *, timeout: float | None = None) -> AsyncIterator[RunEvent]:
        timeout = self.default_timeout if timeout is None else timeout
        request = BoundaryRequest(target="code", method="run", arguments={"code": code, "timeout": timeout})
        context = BoundaryContext(caller="interpreter", session_id=self.session_id)
        events: list[RunEvent] = []
        done = object()
        queue: asyncio.Queue[RunEvent | object] = asyncio.Queue()

        async def call_next(next_request: BoundaryRequest, _: BoundaryContext) -> BoundaryResult:
            next_code = str(next_request.arguments["code"])
            next_timeout = next_request.arguments.get("timeout", timeout)
            async for event in self._stream_unchecked(next_code, timeout=None if next_timeout is None else float(next_timeout)):
                events.append(event)
                await queue.put(event)
            return BoundaryResult(collect_events(events))

        async def run_boundary() -> None:
            try:
                result = await call_boundary(self.boundary_middleware, request, context, call_next)
                if not events and isinstance(result.value, RunResult):
                    await queue.put(RunEvent(kind="run.started", data={"code": code, "timeout": timeout}))
                    await queue.put(result.value.completed_event())
            except Exception as exc:
                kind = str(getattr(exc, "kind", type(exc).__name__))
                if not events:
                    await queue.put(RunEvent(kind="run.started", data={"code": code, "timeout": timeout}))
                await queue.put(
                    RunResult(
                        status="error",
                        error=ErrorInfo(kind=kind, message=str(exc), traceback=str(exc)),
                    ).completed_event()
                )
            finally:
                await queue.put(done)

        task = asyncio.create_task(run_boundary())
        try:
            while True:
                event = await queue.get()
                if event is done:
                    break
                yield event  # type: ignore[misc]
            await task
        finally:
            if not task.done():
                task.cancel()

    async def _stream_unchecked(self, code: str, *, timeout: float | None = None) -> AsyncIterator[RunEvent]:
        timeout = self.default_timeout if timeout is None else timeout
        if self._session is None:
            try:
                async with self:
                    async for event in self._stream_unchecked(code, timeout=timeout):
                        yield event
            except Exception as exc:
                kind = str(getattr(exc, "kind", type(exc).__name__))
                yield RunEvent(kind="run.started", data={"code": code, "timeout": timeout})
                yield RunResult(status="error", error=ErrorInfo(kind=kind, message=str(exc))).completed_event()
            return
        stream = getattr(self._session, "stream", None)
        if stream is not None:
            async for event in stream(code, timeout=timeout):
                yield event
            return
        yield RunEvent(kind="run.started", data={"code": code, "timeout": timeout})
        try:
            result = await self._session.run(code, timeout=timeout)
        except TimeoutError:
            result = RunResult(
                status="timeout",
                error=ErrorInfo(kind="timeout", message=_timeout_message(timeout)),
            )
        except Exception as exc:
            result = RunResult(status="error", error=ErrorInfo(kind=type(exc).__name__, message=str(exc)))
        yield result.completed_event()

    async def restart(self) -> None:
        if self._session is None:
            return
        restart = getattr(self._session, "restart", None)
        if restart is None:
            raise RuntimeError("Current executor session does not support restart")
        await restart()

    async def reset(self) -> None:
        await self.restart()

    async def interrupt(self) -> None:
        if self._session is None:
            return
        interrupt = getattr(self._session, "interrupt", None)
        if interrupt is None:
            raise RuntimeError("Current executor session does not support interrupt")
        await interrupt()

    def as_tool(
        self,
        *,
        name: str = "python_code",
        description: str | None = None,
        timeout: float | None = None,
    ) -> CodeExecutionTool:
        from marionette.agent_tool import create_code_execution_tool

        return create_code_execution_tool(self, name=name, description=description, timeout=timeout)


def _timeout_message(timeout: float | None) -> str:
    if timeout is None:
        return "Execution timed out"
    return f"Execution timed out after {timeout} seconds"
