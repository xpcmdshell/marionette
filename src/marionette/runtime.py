from __future__ import annotations

import asyncio
import glob
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Self
from uuid import uuid4

from marionette.approvals import ApprovalManager, ApprovalStore
from marionette.artifacts import ArtifactStore, MemoryArtifactStore
from marionette.boundary import (
    BoundaryContext,
    BoundaryMiddleware,
    BoundaryRequest,
    BoundaryResult,
    call_boundary,
)
from marionette.dependencies import DependencyManager, MemoryDependencyStore
from marionette.executors._process import _finish_cleanup
from marionette.guest import search_tools, tool_groups
from marionette.services import make_services
from marionette.storage import FileStorage, Storage
from marionette.tool_config import ToolConfig
from marionette.tools import (
    ToolContext,
    ToolRegistry,
    ToolRequest,
)
from marionette.workflows import MemoryWorkflowStore, WorkflowLibrary

if TYPE_CHECKING:
    from marionette.agent_tool import AgentSession, OutputBudget
    from marionette.config import ConfiguredRuntime
    from marionette.executors.base import Executor
    from marionette.pool import SessionPool
    from marionette.session import Session


_OPTIONAL_NAMESPACES = frozenset({"artifacts", "workflows", "deps"})


class Runtime:
    """Application-owned capabilities and workspace shared by all sessions.

    Pass False for artifacts, workflows, or deps to disable that namespace.
    None selects the configured storage backend or the in-memory default.
    """

    def __init__(
        self,
        *,
        tools: ToolConfig | None = None,
        storage: Storage | None = None,
        artifacts: ArtifactStore | Literal[False] | None = None,
        workflows: WorkflowLibrary | Literal[False] | None = None,
        deps: DependencyManager | Sequence[str] | Literal[False] | None = None,
        approvals: ApprovalManager | ApprovalStore | None = None,
        middleware: Sequence[BoundaryMiddleware] = (),
    ) -> None:
        if tools is not None and not isinstance(tools, ToolConfig):
            raise TypeError(
                "tools must be a ToolConfig: use ToolConfig.local(providers), "
                "ToolConfig.directory(path), or ToolConfig.factory('module:factory')"
            )
        self.storage = storage
        if artifacts is False:
            self._artifacts: ArtifactStore | None = None
        elif artifacts is None:
            self._artifacts = (
                storage.artifact_store() if storage is not None else MemoryArtifactStore()
            )
        elif isinstance(artifacts, ArtifactStore):
            self._artifacts = artifacts
        else:
            raise TypeError("artifacts must be an ArtifactStore, None, or False")

        if workflows is False:
            self._workflows: WorkflowLibrary | None = None
        elif workflows is None:
            self._workflows = (
                storage.workflow_library()
                if storage is not None
                else WorkflowLibrary(store=MemoryWorkflowStore())
            )
        elif isinstance(workflows, WorkflowLibrary):
            self._workflows = workflows
        else:
            raise TypeError("workflows must be a WorkflowLibrary, None, or False")

        if deps is False:
            self._deps = None
        elif deps is None:
            self._deps = (
                storage.dependency_manager() if storage is not None else DependencyManager()
            )
        elif isinstance(deps, DependencyManager):
            self._deps = deps
        elif isinstance(deps, Sequence) and not isinstance(deps, (str, bytes)):
            self._deps = DependencyManager(store=MemoryDependencyStore(tuple(deps)))
        else:
            raise TypeError(
                "deps must be a sequence of package requirements, a DependencyManager, or False"
            )
        self._tool_config = tools
        self._registry: ToolRegistry | None = None
        if isinstance(approvals, ApprovalManager):
            self.approvals = approvals
        elif approvals is not None:
            self.approvals = ApprovalManager(approvals)
        else:
            approval_store_factory = getattr(storage, "approval_store", None)
            self.approvals = ApprovalManager(
                approval_store_factory() if callable(approval_store_factory) else None
            )
        self.middleware = tuple(middleware)
        self.artifacts, self.workflows, self.deps = make_services(self.call)
        self._sessions: set[Session] = set()
        self._lock = asyncio.Lock()
        self._tools_lock = asyncio.Lock()
        self._state = "new"
        self._close_task: asyncio.Task[None] | None = None
        self._tool_manifest: list[dict[str, Any]] = []

    @property
    def namespaces(self) -> frozenset[str]:
        """Python namespaces available to every session on this runtime."""
        names = {"tools"}
        if self._artifacts is not None:
            names.add("artifacts")
        if self._workflows is not None:
            names.add("workflows")
        if self._deps is not None:
            names.add("deps")
        return frozenset(names)

    @classmethod
    def from_base(
        cls,
        base: str | Path,
        *,
        allow_runtime_deps: bool = False,
        tools: ToolConfig | None = None,
        storage: Storage | None = None,
        middleware: Sequence[BoundaryMiddleware] = (),
    ) -> Self:
        """Open durable storage and discover tools beneath ``base/tools``.

        An explicit ``tools`` configuration replaces discovery. Providers are
        constructed only when a session starts, where its tools will execute.
        """
        base = Path(base).expanduser().resolve()
        if tools is None:
            tools_dir = base / "tools"
            tools_dir.mkdir(parents=True, exist_ok=True)
            tools = ToolConfig.directory(tools_dir)
        return cls(
            tools=tools,
            storage=storage
            if storage is not None
            else FileStorage(base, layout="flat", allow_runtime_deps=allow_runtime_deps),
            middleware=middleware,
        )

    @classmethod
    def from_config(cls, path: str | Path) -> ConfiguredRuntime:
        """Load a workspace manifest (``marionette.toml``) into a ConfiguredRuntime."""
        from marionette.config import ConfiguredRuntime, WorkspaceConfig

        return ConfiguredRuntime(WorkspaceConfig.from_file(path))

    @property
    def is_running(self) -> bool:
        return self._state == "open"

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> Self:
        async with self._lock:
            if self.is_running:
                return self
            if self._state != "new":
                raise RuntimeError("A closed runtime cannot be reopened")
            self._state = "open"
        return self

    async def close(self) -> None:
        """Reclaim sessions and providers, including under repeated caller cancellation."""
        from marionette.session import _check_shutdown_owner

        _check_shutdown_owner(self)
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        async with self._lock:
            self._state = "closing"
            sessions = tuple(self._sessions)
        results = await asyncio.gather(
            *(session.close() for session in sessions), return_exceptions=True
        )
        try:
            async with self._tools_lock:
                if self._registry is not None:
                    await self._registry.close()
        finally:
            self._state = "closed"
        errors = [result for result in results if isinstance(result, BaseException)]
        if errors:
            raise BaseExceptionGroup("Failed to close runtime sessions", errors)

    def session(
        self,
        *,
        executor: Executor,
        timeout: float | None = None,
        sync_deps: bool = True,
        context: Mapping[str, Any] | None = None,
    ) -> Session:
        """Configure an interpreter, provisioning approved dependencies when started.

        Choose the executor explicitly because execution environments have different
        security boundaries. Set sync_deps=False only when managing packages yourself.
        """
        from marionette.session import Session

        if executor is None:
            raise TypeError(
                "Choose an executor explicitly: LocalPython, Pyodide, MicrosandboxPython, "
                "ModalPython, SpritePython, or RemotePython"
            )
        return Session(
            self, executor=executor, timeout=timeout, sync_deps=sync_deps, context=context
        )

    def agent_session(
        self,
        *,
        executor: Executor,
        timeout: float = 60.0,
        sync_deps: bool = True,
        include_events: bool = False,
        tool_name: str = "python_code",
        tool_description: str | None = None,
        reset_tool_name: str = "reset_session",
        context: Mapping[str, Any] | None = None,
        output_budget: OutputBudget | None = None,
    ) -> AgentSession:
        """Configure a serialized, resettable session handle with agent tool adapters."""
        from marionette.agent_tool import AgentSession

        self._validate_executor(executor)
        return AgentSession(
            self,
            executor=executor,
            timeout=timeout,
            sync_deps=sync_deps,
            include_events=include_events,
            tool_name=tool_name,
            tool_description=tool_description,
            reset_tool_name=reset_tool_name,
            context=context,
            output_budget=output_budget,
        )

    def session_pool(
        self,
        *,
        executor_factory: Callable[[], Executor],
        min_warm: int = 1,
        max_warm: int | None = None,
        idle_ttl: float | None = None,
        timeout: float | None = None,
        sync_deps: bool = True,
    ) -> SessionPool:
        """Create a warm pool of pristine, single-use sessions."""
        from marionette.pool import SessionPool

        return SessionPool(
            self,
            executor_factory=executor_factory,
            min_warm=min_warm,
            max_warm=max_warm,
            idle_ttl=idle_ttl,
            timeout=timeout,
            sync_deps=sync_deps,
        )

    def _validate_executor(self, executor: Executor) -> None:
        tool_host = getattr(executor, "tool_host", None)
        if tool_host not in {"application", "executor", "remote"}:
            raise TypeError(
                "Executors must declare tool_host as 'application', 'executor', or 'remote'"
            )
        sandbox = getattr(executor, "sandbox", None)
        if self._deps is None and getattr(sandbox, "network", None) == "deps-only":
            raise ValueError("Sandbox(network='deps-only') cannot be used when deps is disabled")
        config = self._tool_config
        if config is None:
            return
        if config.local_only and tool_host != "application":
            raise ValueError(
                "ToolConfig.local() requires a local executor (LocalPython or Pyodide). "
                "Use a directory or importable factory for tools in a backend environment."
            )
        if tool_host == "remote":
            raise ValueError(
                "RemotePython connects to an already configured worker. Configure tools on "
                "the satellite's Runtime, not the Runtime connecting through RemotePython."
            )

    async def _prepare_local_tools(self) -> list[dict[str, Any]]:
        # Serialize lazy local registry initialization across concurrent sessions
        # without blocking unrelated backend startups or runtime shutdown.
        async with self._tools_lock:
            self._require_open()
            if self._registry is None:
                self._registry = (
                    ToolRegistry((), ())
                    if self._tool_config is None
                    else await self._tool_config._create_registry()
                )
            self._tool_manifest = list((await self._registry.manifest())["tools"])
            return self._tool_manifest

    async def _call_local_tools(
        self,
        method: str,
        arguments: dict[str, Any],
        *,
        session_id: str,
        caller: str,
        execution_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Any:
        self._require_open()
        request = BoundaryRequest("tools", method, dict(arguments), request_id=str(uuid4()))
        context = BoundaryContext(
            caller=caller,
            session_id=session_id,
            execution_id=execution_id,
            metadata=metadata if metadata is not None else {},
        )
        return (await call_boundary(self.middleware, request, context, self._dispatch)).value

    def _require_open(self) -> None:
        if not self.is_running:
            raise RuntimeError(
                "Enter the runtime before using its capabilities or opening sessions"
            )

    async def call(
        self,
        target: str,
        method: str,
        arguments: dict[str, Any],
        *,
        session_id: str | None = None,
        caller: str = "sdk",
        execution_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Any:
        self._require_open()
        if target == "tools":
            raise ValueError("Tool operations require a session; use session.tools")
        if target not in _OPTIONAL_NAMESPACES:
            raise ValueError(f"Unsupported operation: {target}.{method}")
        if target not in self.namespaces:
            raise PermissionError(f"The {target} namespace is disabled")
        request = BoundaryRequest(target, method, dict(arguments), request_id=str(uuid4()))
        context = BoundaryContext(
            caller=caller,
            session_id=session_id or "workspace",
            execution_id=execution_id,
            metadata=metadata if metadata is not None else {},
        )
        return (await call_boundary(self.middleware, request, context, self._dispatch)).value

    async def _dispatch(self, request: BoundaryRequest, context: BoundaryContext) -> BoundaryResult:
        target, method, args = request.target, request.method, request.arguments
        if target == "tools":
            if method == "list":
                return BoundaryResult(tool_groups(self._tool_manifest))
            if method == "search":
                return BoundaryResult(
                    search_tools(
                        self._tool_manifest, str(args["query"]), int(args.get("limit", 10))
                    )
                )
            if method == "call":
                registry = self._registry
                if registry is None:
                    raise LookupError(f"Tool not found: {args['name']}")
                value = await registry.call(
                    ToolRequest(
                        str(args["name"]),
                        dict(args.get("arguments") or {}),
                        request_id=request.request_id,
                    ),
                    ToolContext(
                        caller=context.caller,
                        session_id=context.session_id,
                        execution_id=context.execution_id,
                        metadata=context.metadata,
                    ),
                )
                return BoundaryResult(value)
        elif target == "artifacts":
            return BoundaryResult(self._artifact_call(method, args))
        elif target == "workflows":
            return BoundaryResult(self._workflow_call(method, args))
        elif target == "deps":
            return BoundaryResult(self._dependency_call(method, args))
        raise ValueError(f"Unsupported operation: {request.name}")

    def _artifact_call(self, method: str, args: dict[str, Any]) -> Any:
        store = self._artifacts
        if store is None:
            raise PermissionError("The artifacts namespace is disabled")
        if method == "save":
            return store.save(
                str(args["name"]),
                args.get("data"),
                description=str(args.get("description") or ""),
                metadata=dict(args.get("metadata") or {}),
            )
        if method == "load":
            return store.load(str(args["name"]))
        if method == "get":
            return store.get(str(args["name"]))
        if method == "exists":
            return store.exists(str(args["name"]))
        if method == "list":
            return store.list()
        if method == "search":
            return _search_artifacts(
                store.list(),
                str(args.get("pattern", "**")),
                prefix=args.get("prefix"),
                metadata=dict(args.get("metadata") or {}),
                limit=args.get("limit"),
            )
        if method == "delete":
            return store.delete(str(args["name"]))
        if method == "export":
            name = str(args["name"])
            metadata = store.get(name)
            if metadata is None:
                raise FileNotFoundError(f"Artifact not found: {name}")
            return {**metadata, "data": store.load(name)}
        if method == "import":
            record = dict(args["record"])
            name = str(record["name"])
            if store.exists(name) and not args.get("overwrite", False):
                raise FileExistsError(f"Artifact already exists: {name}")
            return store.save(
                name,
                record.get("data"),
                description=str(record.get("description") or ""),
                metadata=dict(record.get("metadata") or {}),
            )
        raise ValueError(f"Unsupported artifact operation: {method}")

    def _workflow_call(self, method: str, args: dict[str, Any]) -> Any:
        library = self._workflows
        if library is None:
            raise PermissionError("The workflows namespace is disabled")
        if method == "create":
            return library.create(
                name=str(args["name"]),
                source=str(args["source"]),
                description=str(args.get("description") or ""),
                tags=list(args.get("tags") or ()),
            )
        if method == "update":
            return library.update(
                str(args["name"]),
                source=args.get("source"),
                description=args.get("description"),
                tags=args.get("tags"),
                expected_version=args.get("expected_version"),
            )
        if method == "get":
            return library.get(str(args["name"]))
        if method == "list":
            return library.list()
        if method == "search":
            return library.search(str(args["query"]), limit=int(args.get("limit", 5)))
        if method == "delete":
            return library.delete(str(args["name"]))
        if method == "history":
            return library.history(str(args["name"]))
        if method == "export":
            return library.export(str(args["name"]), version=args.get("version"))
        if method == "import":
            return library.import_workflow(
                dict(args["record"]), overwrite=bool(args.get("overwrite", False))
            )
        raise ValueError(f"Unsupported workflow operation: {method}")

    def _dependency_call(self, method: str, args: dict[str, Any]) -> Any:
        if self._deps is None:
            raise PermissionError("The deps namespace is disabled")
        if method in {"list", "sync"}:
            return self._deps.list()
        if method == "status":
            return self._deps.status()
        if method == "add":
            return self._deps.add(str(args["package"]))
        if method == "remove":
            package = str(args["package"])
            removed = self._deps.remove(package)
            return {
                "removed": [package] if removed else [],
                "not_found": [] if removed else [package],
                "failed": [],
                "removed_from_config": removed,
            }
        raise ValueError(f"Unsupported dependency operation: {method}")


def _search_artifacts(
    artifacts: list[dict[str, Any]],
    pattern: str,
    *,
    prefix: str | None,
    metadata: dict[str, Any],
    limit: int | None,
) -> list[dict[str, Any]]:
    if limit is not None and limit <= 0:
        return []
    matcher = re.compile(glob.translate(pattern, recursive=True, include_hidden=True, seps="/"))
    matches = []
    for artifact in artifacts:
        name = str(artifact["name"])
        if prefix is not None and not name.startswith(prefix):
            continue
        if matcher.match(name) is None:
            continue
        actual = artifact.get("metadata") or {}
        if not all(
            value in actual[key]
            if isinstance(actual.get(key), list | tuple | set)
            else actual.get(key) == value
            for key, value in metadata.items()
        ):
            continue
        matches.append(artifact)
    matches.sort(key=lambda artifact: artifact["name"])
    return matches[:limit]
