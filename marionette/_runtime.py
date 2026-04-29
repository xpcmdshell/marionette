"""
Runtime and Session – the two primary user-facing objects.

    Runtime  – long-lived configuration and resource holder (one per app)
    Session  – single interpreter context with persistent state

Typical embedding::

    # Zero-config (dev / test)
    with marionette.Session() as session:
        result = session.run("x = 40 + 2")
        assert result.variables["x"] == 42

    # Production
    runtime = marionette.Runtime(
        executor=DockerExecutor(image="myapp/sandbox:latest"),
        sandbox=Sandbox(network="deny", memory_mb=512),
        tools=ToolRegistry().from_mcp("mcp+stdio://./tools"),
        middleware=MiddlewareChain().log().deny(when=is_dangerous),
    )
    with runtime.session(metadata={"user_id": user.id}) as session:
        session.install("pandas")
        result = session.run("import pandas as pd; pd.Series([1,2,3]).sum()")
        print(result.result)  # 6
"""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any, Iterator

from marionette._artifacts import ArtifactStore, MemoryArtifactStore
from marionette._deps import DependencyManager, PipDependencyManager
from marionette._executors import Executor, LocalSubprocessExecutor
from marionette._middleware import MiddlewareChain
from marionette._registry import ToolRegistry
from marionette._sandbox import Sandbox
from marionette._types import (
    Artifact,
    ExecutionError,
    ExecutionRecord,
    ExecutionResult,
    MarionetteError,
    MiddlewareDenied,
    SessionCheckpoint,
    ToolError,
    ToolRecord,
    ToolResult,
)


# ---------------------------------------------------------------------------
# Runtime
# ---------------------------------------------------------------------------


class Runtime:
    """
    Long-lived context that holds shared configuration for a family of sessions.

    Think of ``Runtime`` the way you'd think of an ``httpx.Client``:
    construct it once with all your production knobs, then call
    ``runtime.session()`` cheaply as many times as you need.

    All parameters are optional.  The defaults give a working local executor
    with no tools, a permissive sandbox, and in-process artifact storage –
    exactly what you want for quick scripts and tests.

    Parameters
    ----------
    executor:
        The backend that runs Python code.  Defaults to
        ``LocalSubprocessExecutor()``.
    sandbox:
        Resource policy applied to all sessions.  Defaults to
        ``Sandbox.permissive()`` – override for production.
    tools:
        Tool registry.  When ``None``, sessions have no tools and
        ``call_tool`` raises ``KeyError``.
    middleware:
        Ordered middleware chain applied to every execution and tool call.
    artifacts:
        Blob store for execution artifacts.  Defaults to
        ``MemoryArtifactStore()`` (in-process, ephemeral).
    deps:
        Package manager for session venvs.  Defaults to
        ``PipDependencyManager()``.
    session_ttl:
        Seconds after which an idle session is automatically reaped.
        ``None`` → sessions live until explicitly closed.
    max_sessions:
        Maximum concurrent open sessions.  ``None`` → unbounded.

    Example (production)::

        runtime = Runtime(
            executor=DockerExecutor(image="myapp/sandbox:3.12"),
            sandbox=Sandbox(network="deny", memory_mb=512, timeout=60.0),
            tools=(
                ToolRegistry()
                .from_mcp("mcp+stdio://./tools/db_server.py", prefix="db")
                .from_http("https://api.example.com", spec="openapi.yaml")
            ),
            middleware=(
                MiddlewareChain()
                .log(level="INFO")
                .deny(when=lambda r: hasattr(r, "code") and "__import__" in r.code)
                .retry(max_attempts=2, on=TimeoutError)
            ),
            artifacts=S3ArtifactStore("my-artifacts", prefix="prod/"),
            deps=PipDependencyManager(
                pre_install=["pandas==2.2", "numpy>=1.26"],
                allowed_packages=["pandas", "numpy", "matplotlib", "scikit-learn"],
            ),
            session_ttl=3600.0,
            max_sessions=100,
        )
    """

    def __init__(
        self,
        *,
        executor: Executor | None = None,
        sandbox: Sandbox | None = None,
        tools: ToolRegistry | None = None,
        middleware: MiddlewareChain | None = None,
        artifacts: ArtifactStore | None = None,
        deps: DependencyManager | None = None,
        session_ttl: float | None = None,
        max_sessions: int | None = None,
    ) -> None:
        self._executor: Executor = executor or LocalSubprocessExecutor()
        self._sandbox: Sandbox = sandbox or Sandbox.permissive()
        self._tools: ToolRegistry = tools or ToolRegistry()
        self._middleware: MiddlewareChain = middleware or MiddlewareChain()
        self._artifacts: ArtifactStore = artifacts or MemoryArtifactStore()
        self._deps: DependencyManager = deps or PipDependencyManager()
        self._session_ttl = session_ttl
        self._max_sessions = max_sessions
        self._sessions: dict[str, "Session"] = {}
        self._started = False

    # ------------------------------------------------------------------
    # Session factory
    # ------------------------------------------------------------------

    def session(
        self,
        *,
        id: str | None = None,
        metadata: dict[str, Any] | None = None,
        sandbox: Sandbox | None = None,
        variables: dict[str, Any] | None = None,
        timeout: float | None = None,
        middleware: MiddlewareChain | None = None,
    ) -> "Session":
        """
        Create a new ``Session`` scoped to this runtime.

        Parameters
        ----------
        id:
            Explicit session ID.  Auto-generated (UUID4) when ``None``.
        metadata:
            Arbitrary key-value pairs stored on the session and included in
            log records.  Useful for ``user_id``, ``request_id``, etc.
        sandbox:
            Per-session sandbox override.  The runtime's sandbox is used
            when ``None``.
        variables:
            Name→value pairs injected into the interpreter namespace before
            the first cell runs.  Useful for passing host objects in.
        timeout:
            Per-session default cell timeout.  Overrides the sandbox default
            and can be further overridden per ``run()`` call.
        middleware:
            Per-session middleware chain.  When provided, it is appended to
            the runtime-level chain (runtime stages run first).

        Returns
        -------
        Session
            A context-manager-compatible session object.  Call ``__enter__``
            (or use ``with``) to start the interpreter; ``__exit__`` stops it.
        """
        if self._max_sessions and len(self._sessions) >= self._max_sessions:
            raise MarionetteError(
                f"Maximum concurrent sessions reached ({self._max_sessions})"
            )
        session_id = id or str(uuid.uuid4())
        effective_sandbox = sandbox or self._sandbox
        effective_mw = self._middleware
        if middleware is not None:
            combined = self._middleware.copy()
            combined._stages.extend(middleware._stages)
            effective_mw = combined

        sess = Session(
            id=session_id,
            metadata=metadata or {},
            _runtime=self,
            _sandbox=effective_sandbox,
            _initial_variables=variables or {},
            _timeout_override=timeout,
            _middleware=effective_mw,
        )
        self._sessions[session_id] = sess
        return sess

    # ------------------------------------------------------------------
    # Runtime lifecycle
    # ------------------------------------------------------------------

    def start(self) -> "Runtime":
        """
        Start the runtime (load tools, warm up executor pool).

        Called automatically on ``__enter__``; only needed explicitly when
        not using the runtime as a context manager.
        """
        # In a real implementation: load ToolRegistry adapters,
        # warm the executor pool, start idle-reaper background task.
        self._started = True
        return self

    def stop(self) -> None:
        """
        Stop the runtime and close all open sessions.

        Called automatically on ``__exit__``.
        """
        for sess in list(self._sessions.values()):
            try:
                sess.close()
            except Exception:
                pass
        self._sessions.clear()
        self._started = False

    def __enter__(self) -> "Runtime":
        return self.start()

    def __exit__(self, *args: object) -> None:
        self.stop()

    def __repr__(self) -> str:
        return (
            f"Runtime(executor={self._executor!r}, "
            f"sandbox={self._sandbox!r}, "
            f"sessions={len(self._sessions)})"
        )


# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------


class Session:
    """
    A persistent interpreter session.

    A session wraps a single interpreter process (or container, or remote
    kernel) and maintains state across ``run()`` calls.  Variables,
    imports, and installed packages accumulate until ``reset()`` or
    ``close()`` is called.

    The expected usage is as a context manager::

        with runtime.session() as session:
            session.install("pandas")
            r = session.run("import pandas as pd; df = pd.DataFrame({'a': [1]})")
            r = session.run("df.shape")
            assert r.result == (1, 1)

    Sync + async
    ------------
    All methods have both sync (``run``) and async (``run_async``) variants.
    The sync variants are thin wrappers that run the async variants in a
    managed event loop.  In async contexts, prefer the ``_async`` variants
    to avoid blocking.

    State
    -----
    - ``session.variables``  – live snapshot of the interpreter namespace
    - ``session.history``    – immutable list of every execution record
    - ``session.checkpoint()`` / ``session.restore()``  – snapshot/restore

    Thread safety
    -------------
    A single session is **not** thread-safe.  Use one session per thread or
    serialise calls externally.  Multiple sessions from the same runtime
    are independent and may run concurrently.
    """

    def __init__(
        self,
        *,
        id: str,
        metadata: dict[str, Any],
        _runtime: Runtime,
        _sandbox: Sandbox,
        _initial_variables: dict[str, Any],
        _timeout_override: float | None,
        _middleware: MiddlewareChain,
    ) -> None:
        self.id = id
        self.metadata = metadata
        self._runtime = _runtime
        self._sandbox = _sandbox
        self._initial_variables = _initial_variables
        self._timeout_override = _timeout_override
        self._middleware = _middleware

        self._started = False
        self._closed = False
        self._cell_index = 0
        self._call_index = 0
        self._history: list[ExecutionRecord] = []
        self._tool_history: list[ToolRecord] = []
        self._variables: dict[str, Any] = {}

    # ------------------------------------------------------------------
    # Code execution
    # ------------------------------------------------------------------

    def run(
        self,
        code: str,
        *,
        timeout: float | None = None,
        artifacts: bool = True,
    ) -> ExecutionResult:
        """
        Execute a Python code cell and return its result.

        State (variables, imports, installed packages) persists across
        calls.  Each call corresponds to one "cell" in the interpreter.

        Parameters
        ----------
        code:
            Python source code to execute.  Multi-line and multi-statement
            code is supported.  The value of the final expression (if any)
            is available as ``result.result``.
        timeout:
            Override the session/sandbox default timeout for this cell only.
            ``None`` → use session or sandbox default.
        artifacts:
            When ``True`` (default), files written to the sandbox working
            directory during execution are collected and stored in the
            ``ArtifactStore``.  Pass ``False`` to skip collection.

        Returns
        -------
        ExecutionResult
            Always returned; never raises for user-code errors.
            Call ``result.raise_for_error()`` to surface them as exceptions.

        Example::

            r = session.run("x = 1 + 1")
            r = session.run("x * 3")
            assert r.result == 6
        """
        return _run_sync(self.run_async(code, timeout=timeout, artifacts=artifacts))

    async def run_async(
        self,
        code: str,
        *,
        timeout: float | None = None,
        artifacts: bool = True,
    ) -> ExecutionResult:
        """Async variant of ``run``."""
        self._ensure_started()
        effective_timeout = timeout or self._timeout_override or self._sandbox.timeout

        from marionette._middleware import ExecutionRequest

        request = ExecutionRequest(
            code=code,
            session_id=self.id,
            timeout=effective_timeout,
            metadata=dict(self.metadata),
        )

        # Pass through middleware pipeline (deny, log, cache, etc.)
        # In real implementation: _apply_middleware(request) then execute.
        # Shown here as a stub that delegates to the executor.
        start = time.monotonic()
        raw = await self._runtime._executor.execute(  # type: ignore[attr-defined]
            self.id,
            request.code,
            timeout=effective_timeout,
        )
        duration = time.monotonic() - start

        error: ExecutionError | None = None
        if raw.error_type:
            error = ExecutionError(
                raw.error_msg or "Unknown error",
                exc_type=raw.error_type,
                traceback=raw.error_msg,
            )

        collected_artifacts: list[Artifact] = []
        if artifacts:
            for path in raw.artifact_paths:
                aid = str(uuid.uuid4())
                import mimetypes
                mime = mimetypes.guess_type(str(path))[0] or "application/octet-stream"
                uri = self._runtime._artifacts.put(aid, path.read_bytes(), mime_type=mime)
                collected_artifacts.append(
                    Artifact(
                        id=aid,
                        name=path.name,
                        mime_type=mime,
                        size=path.stat().st_size,
                        uri=uri,
                        _store=self._runtime._artifacts,
                    )
                )

        result = ExecutionResult(
            stdout=raw.stdout,
            stderr=raw.stderr,
            result=raw.result_repr,
            artifacts=collected_artifacts,
            error=error,
            duration=duration,
        )

        record = ExecutionRecord(
            cell_index=self._cell_index,
            code=code,
            result=result,
            session_id=self.id,
        )
        self._history.append(record)
        self._cell_index += 1
        return result

    # ------------------------------------------------------------------
    # Tool calls
    # ------------------------------------------------------------------

    def call_tool(self, name: str, /, **kwargs: Any) -> ToolResult:
        """
        Invoke a registered tool and return its result.

        Parameters
        ----------
        name:
            Tool name as registered in the ``ToolRegistry``.
        **kwargs:
            Arguments forwarded to the tool.

        Returns
        -------
        ToolResult
            Always returned; call ``result.raise_for_error()`` to surface
            tool errors as exceptions.

        Example::

            r = session.call_tool("db/query", sql="SELECT 1")
            print(r.output)
        """
        return _run_sync(self.call_tool_async(name, **kwargs))

    async def call_tool_async(self, name: str, /, **kwargs: Any) -> ToolResult:
        """Async variant of ``call_tool``."""
        self._ensure_started()
        tools = self._runtime._tools
        tool = tools.get(name)

        start = time.monotonic()
        try:
            output = await tool.fn(**kwargs)
            error = None
        except Exception as exc:
            output = None
            error = ToolError(str(exc), tool_name=name)

        result = ToolResult(
            name=name,
            output=output,
            artifacts=[],
            error=error,
            duration=time.monotonic() - start,
        )
        record = ToolRecord(
            call_index=self._call_index,
            name=name,
            kwargs=kwargs,
            result=result,
            session_id=self.id,
        )
        self._tool_history.append(record)
        self._call_index += 1
        return result

    # ------------------------------------------------------------------
    # Package installation
    # ------------------------------------------------------------------

    def install(self, *packages: str, upgrade: bool = False) -> None:
        """
        Install packages into the session's virtual environment.

        Package installation is an append-only operation within a session:
        packages cannot be removed without resetting or closing the session.
        ``reset()`` clears the interpreter namespace but keeps installed packages.

        Parameters
        ----------
        *packages:
            PEP 508 requirement strings, e.g. ``"pandas"`` or
            ``"numpy>=1.26,<2.0"``.
        upgrade:
            When ``True``, upgrade already-installed packages.

        Raises
        ------
        DependencyError:
            If the dependency manager's allowlist/denylist rejects a package.

        Example::

            session.install("pandas", "matplotlib")
            session.install("scikit-learn>=1.4")
        """
        return _run_sync(self.install_async(*packages, upgrade=upgrade))

    async def install_async(self, *packages: str, upgrade: bool = False) -> None:
        """Async variant of ``install``."""
        self._ensure_started()
        mgr = self._runtime._deps
        if hasattr(mgr, "check_allowed"):
            for pkg in packages:
                mgr.check_allowed(pkg)  # type: ignore[union-attr]
        # In real implementation: run pip/uv in the session's venv subprocess.

    # ------------------------------------------------------------------
    # State management
    # ------------------------------------------------------------------

    def reset(self) -> None:
        """
        Clear the interpreter namespace and execution history.

        Installed packages are **not** removed; use ``close()`` and open a
        new session to start completely fresh.
        """
        self._ensure_started()
        self._variables.clear()
        self._history.clear()
        self._cell_index = 0
        # In real implementation: send reset command to executor kernel.

    def checkpoint(self) -> SessionCheckpoint:
        """
        Snapshot the current interpreter namespace.

        The checkpoint captures:
        - All top-level variable bindings
        - Import state
        - Cell index counter

        It does **not** capture installed packages (those live in the venv).

        Returns
        -------
        SessionCheckpoint
            Opaque object; pass to ``restore()`` to rewind.
        """
        import pickle
        return SessionCheckpoint(
            session_id=self.id,
            cell_index=self._cell_index,
            _state=pickle.dumps(self._variables),
        )

    def restore(self, checkpoint: SessionCheckpoint) -> None:
        """
        Rewind the session to a previously captured checkpoint.

        Parameters
        ----------
        checkpoint:
            Snapshot created by ``checkpoint()``.

        Raises
        ------
        ValueError:
            If the checkpoint belongs to a different session.
        """
        if checkpoint.session_id != self.id:
            raise ValueError(
                f"Checkpoint session_id {checkpoint.session_id!r} does not match "
                f"this session {self.id!r}"
            )
        import pickle
        self._variables = pickle.loads(checkpoint._state)
        self._cell_index = checkpoint.cell_index
        # In real implementation: send restore payload to executor kernel.

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def variables(self) -> dict[str, Any]:
        """
        Live snapshot of the top-level names in the interpreter namespace.

        The dict is a **copy**; mutating it does not affect the session.
        """
        return dict(self._variables)

    @property
    def history(self) -> list[ExecutionRecord]:
        """Immutable list of every cell executed in this session, in order."""
        return list(self._history)

    @property
    def tool_history(self) -> list[ToolRecord]:
        """Immutable list of every tool call made in this session, in order."""
        return list(self._tool_history)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        """
        Stop the interpreter and release all session resources.

        Called automatically on context-manager ``__exit__``.  Safe to call
        multiple times.
        """
        if self._closed:
            return
        self._closed = True
        self._runtime._sessions.pop(self.id, None)
        # In real implementation: await executor.stop(self.id)

    def __enter__(self) -> "Session":
        self._ensure_started()
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _ensure_started(self) -> None:
        if self._closed:
            raise MarionetteError(f"Session {self.id!r} has been closed")
        if not self._started:
            # In real implementation: await executor.start(self.id, sandbox, env)
            self._variables.update(self._initial_variables)
            self._started = True

    def __repr__(self) -> str:
        status = "closed" if self._closed else "open"
        return (
            f"Session(id={self.id!r}, status={status}, "
            f"cells={self._cell_index}, tools={self._call_index})"
        )


# ---------------------------------------------------------------------------
# Module-level convenience constructor
# ---------------------------------------------------------------------------


def open_session(
    *,
    executor: Executor | None = None,
    sandbox: Sandbox | None = None,
    tools: ToolRegistry | None = None,
    middleware: MiddlewareChain | None = None,
    artifacts: ArtifactStore | None = None,
    deps: DependencyManager | None = None,
    variables: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
    id: str | None = None,
) -> Session:
    """
    Zero-config session factory.  Creates a throwaway ``Runtime`` and returns
    a session from it.

    Use this for quick scripts and tests.  For production, prefer
    ``Runtime(...).session()`` so the runtime is reused across calls.

    All parameters mirror ``Runtime.__init__`` + ``Runtime.session()``.

    Example::

        with marionette.Session() as s:
            r = s.run("1 + 1")
            assert r.result == 2
    """
    runtime = Runtime(
        executor=executor,
        sandbox=sandbox,
        tools=tools,
        middleware=middleware,
        artifacts=artifacts,
        deps=deps,
    )
    runtime.start()
    return runtime.session(variables=variables, metadata=metadata, id=id)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _run_sync(coro: Any) -> Any:
    """Run a coroutine synchronously, reusing a running loop if present."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop and loop.is_running():
        # We are inside an async context (Jupyter, FastAPI, …).
        # Schedule on the running loop and block via a future.
        import concurrent.futures
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()

        async def _run() -> None:
            try:
                fut.set_result(await coro)
            except Exception as exc:
                fut.set_exception(exc)

        loop.create_task(_run())
        return fut.result(timeout=300)

    return asyncio.run(coro)
