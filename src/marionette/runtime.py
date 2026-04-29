from __future__ import annotations

from types import TracebackType
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from marionette.results import RunResult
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
        if self._session is not None:
            return self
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
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        if self._session is None:
            async with self:
                return await self.run(code, timeout=timeout)
        return await self._session.run(code, timeout=timeout)

    async def restart(self) -> None:
        if self._session is None:
            return
        restart = getattr(self._session, "restart", None)
        if restart is None:
            raise RuntimeError("Current executor session does not support restart")
        await restart()

    def as_tool(
        self,
        *,
        name: str = "python_code",
        description: str | None = None,
        timeout: float | None = None,
    ) -> CodeExecutionTool:
        from marionette.agent_tool import create_code_execution_tool

        return create_code_execution_tool(self, name=name, description=description, timeout=timeout)
