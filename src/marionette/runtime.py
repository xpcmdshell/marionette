from __future__ import annotations

import asyncio
import glob
import re
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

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
from marionette.tools import (
    ToolContext,
    ToolMiddleware,
    ToolProvider,
    ToolRegistry,
    ToolRequest,
    load_tool_providers,
)
from marionette.workflows import MemoryWorkflowStore, WorkflowLibrary

if TYPE_CHECKING:
    from marionette.executors.base import Executor
    from marionette.session import Session


class Runtime:
    """Application-owned capabilities and durable workspace, independent of execution location."""

    def __init__(
        self,
        *,
        tools: Sequence[ToolProvider] = (),
        storage: Storage | None = None,
        artifacts: ArtifactStore | None = None,
        workflows: WorkflowLibrary | None = None,
        deps: DependencyManager | Sequence[str] | None = None,
        middleware: Sequence[BoundaryMiddleware] = (),
        tool_middleware: Sequence[ToolMiddleware] = (),
    ) -> None:
        self.storage = storage
        self._artifacts = (
            artifacts
            if artifacts is not None
            else storage.artifact_store()
            if storage is not None
            else MemoryArtifactStore()
        )
        self._workflows = (
            workflows
            if workflows is not None
            else storage.workflow_library()
            if storage is not None
            else WorkflowLibrary(store=MemoryWorkflowStore())
        )
        if deps is None:
            self._deps = (
                storage.dependency_manager() if storage is not None else DependencyManager()
            )
        elif isinstance(deps, DependencyManager):
            self._deps = deps
        elif isinstance(deps, Sequence) and not isinstance(deps, (str, bytes)):
            self._deps = DependencyManager(store=MemoryDependencyStore(tuple(deps)))
        else:
            raise TypeError(
                "deps must be a sequence of package requirements or a DependencyManager"
            )
        self._registry = ToolRegistry(tools, tool_middleware)
        self.middleware = tuple(middleware)
        self.tools, self.artifacts, self.workflows, self.deps = make_services(self.call)
        self._sessions: set[Session] = set()
        self._lock = asyncio.Lock()
        self._state = "new"
        self._close_task: asyncio.Task[None] | None = None
        self._tool_manifest: list[dict[str, Any]] = []

    @classmethod
    def from_base(
        cls,
        base: str | Path,
        *,
        allow_runtime_deps: bool = False,
        tools: Sequence[ToolProvider] = (),
        storage: Storage | None = None,
        middleware: Sequence[BoundaryMiddleware] = (),
        tool_middleware: Sequence[ToolMiddleware] = (),
    ) -> Self:
        base = Path(base).expanduser().resolve()
        (base / "tools").mkdir(parents=True, exist_ok=True)
        return cls(
            tools=(*load_tool_providers(base / "tools"), *tools),
            storage=storage
            if storage is not None
            else FileStorage(base, layout="flat", allow_runtime_deps=allow_runtime_deps),
            middleware=middleware,
            tool_middleware=tool_middleware,
        )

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
            try:
                self._tool_manifest = list((await self._registry.manifest())["tools"])
            except BaseException:
                self._state = "closed"
                await self._registry.close()
                raise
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
            results = await asyncio.gather(
                *(session.close() for session in tuple(self._sessions)), return_exceptions=True
            )
            try:
                await self._registry.close()
            finally:
                self._state = "closed"
            errors = [result for result in results if isinstance(result, BaseException)]
            if errors:
                raise BaseExceptionGroup("Failed to close runtime sessions", errors)

    def session(
        self, *, executor: Executor, timeout: float | None = None, sync_deps: bool = True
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
        return Session(self, executor=executor, timeout=timeout, sync_deps=sync_deps)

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
    ) -> Any:
        self._require_open()
        request = BoundaryRequest(target, method, dict(arguments), request_id=str(uuid4()))
        context = BoundaryContext(caller=caller, session_id=session_id or "workspace")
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
                value = await self._registry.call(
                    ToolRequest(
                        str(args["name"]),
                        dict(args.get("arguments") or {}),
                        request_id=request.request_id,
                    ),
                    ToolContext(caller=context.caller, session_id=context.session_id),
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
