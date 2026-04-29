"""
marionette – persistent code-interpreter sessions with tool orchestration.

Quick start::

    import marionette

    with marionette.Session() as session:
        r = session.run("x = 40 + 2")
        r = session.run("x")
        print(r.result)  # 42

Production::

    runtime = marionette.Runtime(
        executor=marionette.DockerExecutor(image="myapp/sandbox:3.12"),
        sandbox=marionette.Sandbox(network="deny", memory_mb=512),
        tools=(
            marionette.ToolRegistry()
            .from_mcp("mcp+stdio://./tools")
            .from_http("https://api.example.com", spec="openapi.yaml")
        ),
        middleware=(
            marionette.MiddlewareChain()
            .log()
            .deny(when=lambda r: hasattr(r, "code") and "os.system" in r.code)
            .retry(max_attempts=2, on=TimeoutError)
        ),
        artifacts=marionette.S3ArtifactStore("my-artifacts"),
    )
    with runtime.session(metadata={"user_id": "u123"}) as session:
        session.install("pandas", "matplotlib")
        result = session.run("import pandas as pd; pd.Series([1,2,3]).mean()")
        print(result.result)  # 2.0
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------------
from marionette._types import (
    Artifact,
    DependencyError,
    ExecutionError,
    ExecutionRecord,
    ExecutionResult,
    MarionetteError,
    MiddlewareDenied,
    SandboxViolation,
    SessionCheckpoint,
    ToolError,
    ToolRecord,
    ToolResult,
)

# ---------------------------------------------------------------------------
# Sandbox
# ---------------------------------------------------------------------------
from marionette._sandbox import (
    CommandPolicy,
    FilePolicy,
    ImportPolicy,
    NetworkPolicy,
    Sandbox,
)

# ---------------------------------------------------------------------------
# Middleware
# ---------------------------------------------------------------------------
from marionette._middleware import (
    CacheStore,
    ExecutionRequest,
    MemoryCacheStore,
    MiddlewareChain,
    ToolRequest,
)

# ---------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------
from marionette._registry import (
    CLIToolConfig,
    HTTPToolConfig,
    MCPServerConfig,
    Tool,
    ToolAdapter,
    ToolRegistry,
)

# ---------------------------------------------------------------------------
# Executors
# ---------------------------------------------------------------------------
from marionette._executors import (
    DockerExecutor,
    Executor,
    LocalSubprocessExecutor,
    RawExecutionOutput,
    RemoteExecutor,
)

# ---------------------------------------------------------------------------
# Dependency managers
# ---------------------------------------------------------------------------
from marionette._deps import (
    DependencyManager,
    PipDependencyManager,
    UvDependencyManager,
)

# ---------------------------------------------------------------------------
# Artifact stores
# ---------------------------------------------------------------------------
from marionette._artifacts import (
    ArtifactStore,
    LocalArtifactStore,
    MemoryArtifactStore,
    S3ArtifactStore,
)

# ---------------------------------------------------------------------------
# Runtime + Session
# ---------------------------------------------------------------------------
from marionette._runtime import (
    Runtime,
    Session as _Session,
    open_session,
)


class Session(_Session):
    """
    Convenience constructor that creates a throwaway ``Runtime`` internally.

    Identical to calling ``marionette.Runtime(**kwargs).session()``.

    Parameters
    ----------
    executor, sandbox, tools, middleware, artifacts, deps:
        Forwarded to the throwaway ``Runtime``.
    variables:
        Name→value pairs injected into the interpreter namespace.
    metadata:
        Arbitrary metadata attached to the session (included in log records).
    id:
        Explicit session ID.  Auto-generated when ``None``.

    Example::

        with marionette.Session() as s:
            r = s.run("2 ** 10")
            assert r.result == 1024
    """

    def __new__(  # type: ignore[override]
        cls,
        *,
        executor: Executor | None = None,
        sandbox: Sandbox | None = None,
        tools: ToolRegistry | None = None,
        middleware: MiddlewareChain | None = None,
        artifacts: ArtifactStore | None = None,
        deps: DependencyManager | None = None,
        variables: dict | None = None,
        metadata: dict | None = None,
        id: str | None = None,
    ) -> _Session:  # type: ignore[misc]
        return open_session(
            executor=executor,
            sandbox=sandbox,
            tools=tools,
            middleware=middleware,
            artifacts=artifacts,
            deps=deps,
            variables=variables,
            metadata=metadata,
            id=id,
        )


__all__ = [
    # Core
    "Runtime",
    "Session",
    # Results
    "ExecutionResult",
    "ToolResult",
    "Artifact",
    "ExecutionRecord",
    "ToolRecord",
    "SessionCheckpoint",
    # Sandbox
    "Sandbox",
    "FilePolicy",
    "NetworkPolicy",
    "ImportPolicy",
    "CommandPolicy",
    # Middleware
    "MiddlewareChain",
    "CacheStore",
    "MemoryCacheStore",
    "ExecutionRequest",
    "ToolRequest",
    # Tools
    "ToolRegistry",
    "Tool",
    "ToolAdapter",
    "MCPServerConfig",
    "CLIToolConfig",
    "HTTPToolConfig",
    # Executors
    "LocalSubprocessExecutor",
    "DockerExecutor",
    "RemoteExecutor",
    "Executor",
    "RawExecutionOutput",
    # Dependency managers
    "PipDependencyManager",
    "UvDependencyManager",
    "DependencyManager",
    # Artifact stores
    "MemoryArtifactStore",
    "LocalArtifactStore",
    "S3ArtifactStore",
    "ArtifactStore",
    # Errors
    "MarionetteError",
    "ExecutionError",
    "ToolError",
    "SandboxViolation",
    "MiddlewareDenied",
    "DependencyError",
]

__version__ = "0.1.0"
