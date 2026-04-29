"""
Executor backends – where code actually runs.

All executors implement the ``Executor`` protocol:

    start(session_id, sandbox, env) -> None
    execute(session_id, code, timeout) -> RawExecutionOutput
    reset(session_id) -> None
    stop(session_id) -> None

Three implementations ship out of the box:

    LocalSubprocessExecutor  – spawns a persistent Python child process (default)
    DockerExecutor           – spawns a container per session via the Docker SDK
    RemoteExecutor           – delegates to an HTTP execution service

Implement ``Executor`` to plug in Firecracker microVMs, Kubernetes jobs,
WebAssembly runtimes, or any other backend.
"""

from __future__ import annotations

import os
import ssl
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from marionette._sandbox import Sandbox


# ---------------------------------------------------------------------------
# Wire type – raw output before the runtime wraps it in ExecutionResult
# ---------------------------------------------------------------------------


@dataclass
class RawExecutionOutput:
    """
    Low-level output from an executor before the runtime post-processes it.

    Fields
    ------
    stdout:      Captured stdout bytes.
    stderr:      Captured stderr bytes.
    result_repr: ``repr()`` of the last evaluated expression (if any).
    artifact_paths: Paths to files written during execution.  The runtime
                    reads them and forwards them to the ``ArtifactStore``.
    error_type:  Exception class name, or ``None`` if execution succeeded.
    error_msg:   Exception message / traceback string.
    duration:    Wall-clock seconds.
    """

    stdout: str
    stderr: str
    result_repr: str | None
    artifact_paths: list[Path]
    error_type: str | None
    error_msg: str | None
    duration: float


# ---------------------------------------------------------------------------
# Protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class Executor(Protocol):
    """
    Backend that manages interpreter processes / containers for sessions.

    Lifecycle (per session)::

        executor.start(session_id, sandbox, env)
        output = executor.execute(session_id, code, timeout=10.0)
        executor.reset(session_id)
        executor.stop(session_id)

    All methods may raise ``MarionetteError`` subclasses; the runtime
    translates them into user-facing ``ExecutionResult.error`` where
    appropriate.
    """

    async def start(
        self,
        session_id: str,
        sandbox: Sandbox,
        env: dict[str, str],
    ) -> None:
        """
        Provision a new interpreter for ``session_id``.
        Called once per session, before the first ``execute``.
        """
        ...

    async def execute(
        self,
        session_id: str,
        code: str,
        *,
        timeout: float | None,
    ) -> RawExecutionOutput:
        """Submit a code cell and return its raw output."""
        ...

    async def reset(self, session_id: str) -> None:
        """
        Clear the interpreter namespace without tearing down the process.
        Installed packages are preserved.
        """
        ...

    async def stop(self, session_id: str) -> None:
        """Tear down the interpreter process / container for ``session_id``."""
        ...


# ---------------------------------------------------------------------------
# LocalSubprocessExecutor  (default)
# ---------------------------------------------------------------------------


class LocalSubprocessExecutor:
    """
    Runs each session in a persistent Python child process connected via
    a private socket pair.

    This is the default executor.  It is low-overhead (< 100 ms start-up
    on a warm machine), requires no Docker, and works everywhere CPython
    runs.  The child process is a minimal "kernel" that evaluates cells,
    captures output, and serialises results back over the socket.

    Security note
    -------------
    Code runs in a **separate process** so the parent's memory cannot be
    directly read, but it shares the OS user, filesystem, and network with
    the host.  Apply OS-level isolation (namespaces, seccomp, pledge/unveil)
    via ``sandbox`` policies if stricter isolation is required.

    Parameters
    ----------
    python:
        Path to the Python interpreter to use.  Defaults to the currently
        running interpreter (``sys.executable``).
    env:
        Extra environment variables merged into the child's environment.
    cwd:
        Working directory for child processes.  Defaults to the current
        directory at ``Runtime`` construction time.
    max_idle_seconds:
        Idle child processes are reaped after this many seconds.
        ``None`` → keep alive indefinitely.

    Example::

        executor = LocalSubprocessExecutor(python="/usr/bin/python3.12")
    """

    def __init__(
        self,
        *,
        python: str | Path | None = None,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
        max_idle_seconds: float | None = 300.0,
    ) -> None:
        self.python = Path(python) if python else None   # None → sys.executable
        self.env = env or {}
        self.cwd = Path(cwd) if cwd else Path.cwd()
        self.max_idle_seconds = max_idle_seconds

    def __repr__(self) -> str:
        return f"LocalSubprocessExecutor(python={self.python or 'sys.executable'})"


# ---------------------------------------------------------------------------
# DockerExecutor
# ---------------------------------------------------------------------------


class DockerExecutor:
    """
    Runs each session in an isolated Docker container.

    Each session gets its own container; the container is stopped and removed
    when the session closes.  This provides strong filesystem and process
    isolation without requiring OS-level privilege.

    ``docker`` SDK is a soft dependency (``pip install docker``).

    Parameters
    ----------
    image:
        Docker image to use.  Defaults to ``python:3.12-slim``.
    dockerfile:
        Path to a ``Dockerfile`` to build on first use.  Takes precedence
        over ``image`` when provided.
    volumes:
        Host-path → container-path mount mappings
        (e.g. ``{"/host/data": "/data"}``).
    env:
        Environment variables injected into the container.
    network:
        Docker network mode: ``"none"`` (default, no network),
        ``"host"``, ``"bridge"``, or a named network.
    memory:
        Memory limit string, e.g. ``"512m"``, ``"2g"``.
    cpus:
        CPU quota, e.g. ``0.5`` for half a core.
    labels:
        Extra Docker labels applied to containers.

    Example::

        executor = DockerExecutor(
            image="myapp/sandbox:latest",
            network="none",
            memory="1g",
            volumes={"/host/models": "/models:ro"},
        )
    """

    def __init__(
        self,
        *,
        image: str = "python:3.12-slim",
        dockerfile: str | Path | None = None,
        volumes: dict[str, str] | None = None,
        env: dict[str, str] | None = None,
        network: str = "none",
        memory: str | None = None,
        cpus: float | None = None,
        labels: dict[str, str] | None = None,
    ) -> None:
        self.image = image
        self.dockerfile = Path(dockerfile) if dockerfile else None
        self.volumes = volumes or {}
        self.env = env or {}
        self.network = network
        self.memory = memory
        self.cpus = cpus
        self.labels = labels or {}

    def __repr__(self) -> str:
        return f"DockerExecutor(image={self.image!r}, network={self.network!r})"


# ---------------------------------------------------------------------------
# RemoteExecutor
# ---------------------------------------------------------------------------


class RemoteExecutor:
    """
    Delegates execution to a remote marionette execution service over HTTP.

    This enables centralised, horizontally-scalable execution tiers while
    keeping the client library lightweight.  The remote service handles
    containerisation, resource limits, and artifact storage independently.

    Parameters
    ----------
    base_url:
        Root URL of the remote execution service.
    auth:
        An ``httpx.Auth`` instance (bearer token, API key, mTLS, …).
    tls:
        Custom ``ssl.SSLContext`` for mutual TLS or private CA verification.
    timeout:
        Default request timeout for the HTTP connection to the service.
        Note: individual execution timeouts are forwarded in the request body.
    headers:
        Extra HTTP headers forwarded with every request.

    Example::

        executor = RemoteExecutor(
            base_url="https://exec.internal.example.com",
            auth=httpx.BearerAuth(os.environ["EXEC_API_TOKEN"]),
        )
    """

    def __init__(
        self,
        *,
        base_url: str,
        auth: Any | None = None,          # httpx.Auth; avoid hard import
        tls: ssl.SSLContext | None = None,
        timeout: float = 30.0,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.auth = auth
        self.tls = tls
        self.timeout = timeout
        self.headers = headers or {}

    def __repr__(self) -> str:
        return f"RemoteExecutor(base_url={self.base_url!r})"
