from __future__ import annotations

from types import TracebackType
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from marionette.results import ErrorInfo, RunEvent, RunResult, collect_events
from marionette.sandbox import Sandbox
from marionette.artifacts import ArtifactStore
from marionette.dependencies import DependencyManager
from marionette.storage import Storage
from marionette.tools import ToolProvider, ToolRegistry, ToolMiddleware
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
    ) -> None:
        self.executor = executor
        self.sandbox = sandbox or Sandbox.locked()
        self.tool_registry = ToolRegistry(tools, middleware)
        self.storage = storage
        self.artifacts = artifacts if artifacts is not None else storage.artifact_store() if storage is not None else None
        self.workflows = workflows if workflows is not None else storage.workflow_library() if storage is not None else None
        self.deps = deps if deps is not None else storage.dependency_manager() if storage is not None else None
        self.session_id = f"session-{uuid4()}"
        self._session: Any | None = None

    @property
    def is_running(self) -> bool:
        return self._session is not None

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def start(self) -> Self:
        if self._session is None:
            self._session = await self.executor.open(
                session_id=self.session_id,
                sandbox=self.sandbox,
                tool_registry=self.tool_registry,
                artifacts=self.artifacts,
                workflows=self.workflows,
                deps=self.deps,
            )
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
        return collect_events([event async for event in self.stream(code, timeout=timeout)])

    async def stream(self, code: str, *, timeout: float | None = None) -> AsyncIterator[RunEvent]:
        if self._session is None:
            try:
                async with self:
                    async for event in self.stream(code, timeout=timeout):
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
                error=ErrorInfo(kind="timeout", message=f"Execution timed out after {timeout} seconds"),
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
