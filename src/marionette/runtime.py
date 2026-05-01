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
            try:
                self._session = await self.executor.open(
                    **open_kwargs,
                )
                if self.sync_deps_on_start and self.deps is not None:
                    result = await self.run("await deps.sync()", timeout=self.default_timeout)
                    if result.status != "ok":
                        message = result.error.message if result.error is not None else "dependency sync failed"
                        raise RuntimeError(message)
            except Exception:
                if self._session is not None:
                    await self._session.close()
                    self._session = None
                await self.tool_registry.close()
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
        await self.tool_registry.close()

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        timeout = self.default_timeout if timeout is None else timeout
        return collect_events([event async for event in self.stream(code, timeout=timeout)])

    async def list_tools(self) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary("tools", "list", {})

    async def search_tools(self, query: str, *, limit: int = 10) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary("tools", "search", {"query": query, "limit": limit})

    async def list_workflows(self) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary("workflows", "list", {})

    async def search_workflows(self, query: str, *, limit: int = 5) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary(
            "workflows",
            "search",
            {"query": query, "limit": limit},
        )

    async def get_workflow(self, name: str) -> dict[str, Any] | None:
        return await self._call_sdk_boundary("workflows", "get", {"name": name})

    async def create_workflow(
        self,
        *,
        name: str,
        source: str,
        description: str = "",
        tags: list[str] | tuple[str, ...] = (),
    ) -> dict[str, Any]:
        created = await self._call_sdk_boundary(
            "workflows",
            "create",
            {"name": name, "source": source, "description": description, "tags": list(tags)},
        )
        await self._refresh_workflow_bindings_if_running()
        return created

    async def update_workflow(
        self,
        name: str,
        *,
        source: str | None = None,
        description: str | None = None,
        tags: list[str] | tuple[str, ...] | None = None,
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        updated = await self._call_sdk_boundary(
            "workflows",
            "update",
            {
                "name": name,
                "source": source,
                "description": description,
                "tags": None if tags is None else list(tags),
                "expected_version": expected_version,
            },
        )
        await self._refresh_workflow_bindings_if_running()
        return updated

    async def workflow_history(self, name: str) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary("workflows", "history", {"name": name})

    async def export_workflow(self, name: str, *, version: int | None = None) -> dict[str, Any]:
        return await self._call_sdk_boundary("workflows", "export", {"name": name, "version": version})

    async def import_workflow(self, record: dict[str, Any], *, overwrite: bool = False) -> dict[str, Any]:
        imported = await self._call_sdk_boundary(
            "workflows", "import", {"record": dict(record), "overwrite": overwrite}
        )
        await self._refresh_workflow_bindings_if_running()
        return imported

    async def delete_workflow(self, name: str) -> bool:
        deleted = await self._call_sdk_boundary("workflows", "delete", {"name": name})
        if deleted:
            await self._refresh_workflow_bindings_if_running()
        return deleted

    async def list_artifacts(self) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary("artifacts", "list", {})

    async def search_artifacts(
        self,
        query: str = "",
        *,
        prefix: str | None = None,
        metadata: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        return await self._call_sdk_boundary(
            "artifacts",
            "search",
            {"query": query, "prefix": prefix, "metadata": metadata or {}, "limit": limit},
        )

    async def save_artifact(
        self,
        name: str,
        data: Any,
        *,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await self._call_sdk_boundary(
            "artifacts",
            "save",
            {"name": name, "data": data, "description": description, "metadata": metadata or {}},
        )

    async def load_artifact(self, name: str) -> Any:
        return await self._call_sdk_boundary("artifacts", "load", {"name": name})

    async def get_artifact(self, name: str) -> dict[str, Any] | None:
        return await self._call_sdk_boundary("artifacts", "get", {"name": name})

    async def delete_artifact(self, name: str) -> None:
        await self._call_sdk_boundary("artifacts", "delete", {"name": name})

    async def export_artifact(self, name: str) -> dict[str, Any]:
        return await self._call_sdk_boundary("artifacts", "export", {"name": name})

    async def import_artifact(self, record: dict[str, Any], *, overwrite: bool = False) -> dict[str, Any]:
        return await self._call_sdk_boundary(
            "artifacts", "import", {"record": dict(record), "overwrite": overwrite}
        )

    async def list_deps(self) -> list[str]:
        return await self._call_sdk_boundary("deps", "list", {})

    async def add_dep(self, package: str) -> Any:
        normalized = await self._call_sdk_boundary("deps", "add", {"package": package})
        if self.is_running:
            synced = await self._sync_deps_if_running()
            return {"package": normalized, "synced": True, **dict(synced)}
        return {
            "package": normalized,
            "synced": False,
            "installed": [],
            "already_present": [],
            "failed": [],
            "diagnostics": [],
        }

    async def remove_dep(self, package: str) -> bool:
        return await self._call_sdk_boundary("deps", "remove", {"package": package})

    async def deps_status(self) -> dict[str, Any]:
        return await self._call_sdk_boundary("deps", "status", {})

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

    def _require_workflows(self) -> WorkflowLibrary:
        if self.workflows is None:
            raise RuntimeError("No workflow library configured")
        return self.workflows

    def _require_artifacts(self) -> ArtifactStore:
        if self.artifacts is None:
            raise RuntimeError("No artifact store configured")
        return self.artifacts

    def _require_deps(self) -> DependencyManager:
        if self.deps is None:
            raise RuntimeError("No dependency manager configured")
        return self.deps

    async def _call_sdk_boundary(self, target: str, method: str, arguments: dict[str, Any]) -> Any:
        request = BoundaryRequest(target=target, method=method, arguments=arguments)
        context = BoundaryContext(caller="sdk", session_id=self.session_id)
        return (await call_boundary(self.boundary_middleware, request, context, self._dispatch_sdk_boundary)).value

    async def _dispatch_sdk_boundary(self, request: BoundaryRequest, context: BoundaryContext) -> BoundaryResult:
        del context
        if request.target == "tools":
            if request.method == "list":
                return BoundaryResult(list((await self.tool_registry.manifest()).get("tools", [])))
            if request.method == "search":
                records = list((await self.tool_registry.manifest()).get("tools", []))
                return BoundaryResult(
                    _search_records(
                        records,
                        str(request.arguments["query"]),
                        limit=int(request.arguments.get("limit") or 10),
                    )
                )
        if request.target == "workflows":
            workflows = self._require_workflows()
            if request.method == "list":
                return BoundaryResult(workflows.list())
            if request.method == "search":
                return BoundaryResult(
                    workflows.search(str(request.arguments["query"]), limit=int(request.arguments.get("limit") or 5))
                )
            if request.method == "get":
                return BoundaryResult(workflows.get(str(request.arguments["name"])))
            if request.method == "create":
                return BoundaryResult(
                    workflows.create(
                        name=str(request.arguments["name"]),
                        source=str(request.arguments["source"]),
                        description=str(request.arguments.get("description") or ""),
                        tags=list(request.arguments.get("tags") or ()),
                    )
                )
            if request.method == "update":
                return BoundaryResult(
                    workflows.update(
                        str(request.arguments["name"]),
                        source=str(request.arguments["source"]) if request.arguments.get("source") is not None else None,
                        description=str(request.arguments["description"])
                        if request.arguments.get("description") is not None
                        else None,
                        tags=list(request.arguments["tags"]) if request.arguments.get("tags") is not None else None,
                        expected_version=int(request.arguments["expected_version"])
                        if request.arguments.get("expected_version") is not None
                        else None,
                    )
                )
            if request.method == "history":
                return BoundaryResult(workflows.history(str(request.arguments["name"])))
            if request.method == "export":
                return BoundaryResult(
                    workflows.export(
                        str(request.arguments["name"]),
                        version=int(request.arguments["version"])
                        if request.arguments.get("version") is not None
                        else None,
                    )
                )
            if request.method == "import":
                return BoundaryResult(
                    workflows.import_workflow(
                        dict(request.arguments["record"]),
                        overwrite=bool(request.arguments.get("overwrite")),
                    )
                )
            if request.method == "delete":
                return BoundaryResult(workflows.delete(str(request.arguments["name"])))
        if request.target == "artifacts":
            artifacts = self._require_artifacts()
            if request.method == "list":
                return BoundaryResult(artifacts.list())
            if request.method == "search":
                return BoundaryResult(
                    _search_artifacts(
                        artifacts.list(),
                        str(request.arguments.get("query") or ""),
                        prefix=str(request.arguments["prefix"]) if request.arguments.get("prefix") is not None else None,
                        metadata=dict(request.arguments.get("metadata") or {}),
                        limit=int(request.arguments["limit"]) if request.arguments.get("limit") is not None else None,
                    )
                )
            if request.method == "save":
                return BoundaryResult(
                    artifacts.save(
                        str(request.arguments["name"]),
                        request.arguments.get("data"),
                        description=str(request.arguments.get("description") or ""),
                        metadata=dict(request.arguments.get("metadata") or {}),
                    )
                )
            if request.method == "load":
                return BoundaryResult(artifacts.load(str(request.arguments["name"])))
            if request.method == "get":
                return BoundaryResult(artifacts.get(str(request.arguments["name"])))
            if request.method == "delete":
                artifacts.delete(str(request.arguments["name"]))
                return BoundaryResult(None)
            if request.method == "export":
                name = str(request.arguments["name"])
                metadata = artifacts.get(name)
                if metadata is None:
                    raise FileNotFoundError(f"Artifact not found: {name}")
                return BoundaryResult({**metadata, "data": artifacts.load(name)})
            if request.method == "import":
                record = dict(request.arguments["record"])
                name = str(record["name"])
                if artifacts.exists(name) and not request.arguments.get("overwrite"):
                    raise FileExistsError(f"Artifact already exists: {name}")
                return BoundaryResult(
                    artifacts.save(
                        name,
                        record.get("data"),
                        description=str(record.get("description") or ""),
                        metadata=dict(record.get("metadata") or {}),
                    )
                )
        if request.target == "deps":
            deps = self._require_deps()
            if request.method == "list":
                return BoundaryResult(deps.list())
            if request.method == "add":
                return BoundaryResult(deps.add(str(request.arguments["package"])))
            if request.method == "remove":
                return BoundaryResult(deps.remove(str(request.arguments["package"])))
            if request.method == "status":
                return BoundaryResult(deps.status())
        raise ValueError(f"Unsupported SDK boundary call {request.name}")

    async def _refresh_workflow_bindings_if_running(self) -> None:
        if not self.is_running:
            return
        refresh_manifest = getattr(self._session, "refresh_manifest", None)
        if callable(refresh_manifest):
            await refresh_manifest()
            return
        result = await self._run_internal("await workflows.refresh()")
        if result.status != "ok":
            message = result.error.message if result.error is not None else "workflow binding refresh failed"
            raise RuntimeError(message)

    async def _sync_deps_if_running(self) -> Any:
        sync_dependencies = getattr(self._session, "sync_dependencies", None)
        if callable(sync_dependencies):
            return await sync_dependencies(self._require_deps().list(), timeout=self.default_timeout)
        result = await self._run_internal("await deps.sync()")
        if result.status != "ok":
            message = result.error.message if result.error is not None else "dependency sync failed"
            raise RuntimeError(message)
        return result.value

    async def _run_internal(self, code: str) -> RunResult:
        if self._session is None:
            raise RuntimeError("Runtime is not running")
        run = getattr(self._session, "run", None)
        if run is not None:
            return await run(code, timeout=self.default_timeout)
        return collect_events([event async for event in self._stream_unchecked(code, timeout=self.default_timeout)])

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


def _search_records(records: list[dict[str, Any]], query: str, *, limit: int) -> list[dict[str, Any]]:
    if limit <= 0:
        return []
    query_tokens = _tokens(query)
    if not query_tokens:
        return records[:limit]
    scored: list[tuple[int, str, dict[str, Any]]] = []
    for record in records:
        text = " ".join(
            [
                str(record.get("name") or ""),
                str(record.get("description") or ""),
                str(record.get("namespace_description") or ""),
                " ".join(map(str, record.get("tags") or ())),
            ]
        )
        score = len(query_tokens & _tokens(text))
        if score:
            scored.append((score, str(record.get("name") or ""), record))
    scored.sort(key=lambda item: (-item[0], item[1]))
    return [record for _, _, record in scored[:limit]]


def _tokens(text: str) -> set[str]:
    return {token for token in text.lower().replace(".", " ").replace("_", " ").split() if token}


def _search_artifacts(
    artifacts: list[dict[str, Any]],
    query: str,
    *,
    prefix: str | None,
    metadata: dict[str, Any],
    limit: int | None,
) -> list[dict[str, Any]]:
    query_tokens = _tokens(query)
    matches: list[tuple[int, str, dict[str, Any]]] = []
    for artifact in artifacts:
        name = str(artifact.get("name") or "")
        if prefix is not None and not name.startswith(prefix):
            continue
        artifact_metadata = dict(artifact.get("metadata") or {})
        if not _metadata_matches(artifact_metadata, metadata):
            continue
        haystack = _tokens(f"{name} {artifact.get('description') or ''} {' '.join(map(str, artifact_metadata.values()))}")
        score = len(query_tokens & haystack) if query_tokens else 1
        if score:
            matches.append((score, name, artifact))
    matches.sort(key=lambda item: (-item[0], item[1]))
    selected = [artifact for _, _, artifact in matches]
    return selected if limit is None else selected[:limit]


def _metadata_matches(candidate: dict[str, Any], expected: dict[str, Any]) -> bool:
    for key, expected_value in expected.items():
        candidate_value = candidate.get(key)
        if isinstance(candidate_value, list | tuple | set):
            if expected_value not in candidate_value:
                return False
            continue
        if candidate_value != expected_value:
            return False
    return True
