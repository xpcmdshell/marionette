"""
Usage 3 – Production embedding with all knobs engaged.

Shows a realistic multi-tenant data-science application that:
- Runs code in Docker containers (one per user session)
- Stores artifacts in S3
- Enforces per-user quotas via the sandbox
- Uses MCP + HTTP tools
- Applies a full middleware pipeline
- Exposes an async FastAPI endpoint
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import marionette
from marionette import (
    CommandPolicy,
    DependencyError,
    DockerExecutor,
    ExecutionError,
    FilePolicy,
    MiddlewareChain,
    MiddlewareDenied,
    NetworkPolicy,
    PipDependencyManager,
    Runtime,
    S3ArtifactStore,
    Sandbox,
    ToolRegistry,
    UvDependencyManager,
)
from marionette._middleware import ExecutionRequest, ToolRequest


# ── Shared helpers used by middleware ─────────────────────────────────────


BLOCKED_PATTERNS = [
    "os.system",
    "subprocess",
    "__import__('os')",
    "open('/etc",
    "open(\"/etc",
]


def _is_dangerous(request: ExecutionRequest | ToolRequest) -> bool:
    if isinstance(request, ExecutionRequest):
        return any(p in request.code for p in BLOCKED_PATTERNS)
    return False


async def _security_log(record: Any) -> None:
    """Send denials to your SIEM / audit log."""
    import logging
    logging.getLogger("marionette.security").warning("DENIED: %s", record)


async def _human_approval_gate(request: ExecutionRequest | ToolRequest) -> bool:
    """
    Example: check an async approval queue.
    In production this might poll a Slack bot or compliance system.
    """
    # Stub: always approve in this example
    return True


# ── Production runtime (constructed once at app start) ────────────────────


def build_production_runtime() -> Runtime:
    """
    Construct the shared Runtime for a multi-tenant data-science platform.

    This is called once at application startup and shared across all
    HTTP requests.  Individual sessions are created per request/user.
    """
    return Runtime(
        # ── Executor ───────────────────────────────────────────────────
        executor=DockerExecutor(
            image="myapp/sandbox:3.12-slim",
            network="none",               # containers have no network
            memory="1g",
            cpus=1.0,
            volumes={
                str(Path.cwd() / "shared_data"): "/data:ro",  # read-only shared data
            },
            labels={"app": "marionette", "env": "production"},
        ),

        # ── Sandbox ────────────────────────────────────────────────────
        sandbox=Sandbox(
            files=FilePolicy(
                read_paths=[Path("/data")],
                write_paths=[Path("/workspace")],
                deny_paths=[Path("/etc"), Path("/proc"), Path("/sys")],
                mode="rw",
            ),
            network=NetworkPolicy(mode="deny"),
            commands=CommandPolicy(mode="deny"),
            memory_mb=900,
            cpu_percent=90,
            timeout=120.0,
        ),

        # ── Tools ──────────────────────────────────────────────────────
        tools=(
            ToolRegistry()
            # Internal data tools via MCP
            .from_mcp(
                "mcp+stdio://./tools/database_server.py",
                prefix="db",
                env={"DB_URL": os.environ.get("DATABASE_URL", "")},
            )
            # External forecasting API via OpenAPI spec
            .from_http(
                "https://api.forecasting.example.com/v2",
                spec="./specs/forecasting.yaml",
                headers={"X-API-Version": "2024-01"},
                prefix="forecast",
            )
            # Simple Python utility tools
            .register(
                "format_currency",
                lambda amount, currency="USD": f"{currency} {amount:,.2f}",
                description="Format a number as a currency string",
            )
        ),

        # ── Middleware ─────────────────────────────────────────────────
        middleware=(
            MiddlewareChain()
            # 1. Structured logging first – captures every request
            .log(level="INFO")
            # 2. Hard deny on known-dangerous patterns
            .deny(
                when=_is_dangerous,
                message="Code contains prohibited construct",
                rule="security-001",
            )
            # 3. Compliance gate for tool calls that touch external APIs
            .approve(
                handler=_human_approval_gate,
                timeout=30.0,
            )
            # 4. Cache pure-function tool results for 5 minutes
            .cache(
                ttl=300,
                key=lambda r: (
                    f"tool:{r.name}:{sorted(r.kwargs.items())}"  # type: ignore[union-attr]
                    if isinstance(r, ToolRequest)
                    else None   # don't cache code execution
                ),
            )
            # 5. Retry transient errors (network blips, container restarts)
            .retry(max_attempts=2, backoff=0.5, on=TimeoutError)
        ),

        # ── Artifact storage ───────────────────────────────────────────
        artifacts=S3ArtifactStore(
            bucket=os.environ.get("ARTIFACT_BUCKET", "myapp-artifacts"),
            prefix="sessions/",
        ),

        # ── Dependency management ──────────────────────────────────────
        deps=PipDependencyManager(
            pre_install=[
                "pandas==2.2.*",
                "numpy>=1.26,<2",
                "matplotlib>=3.8",
                "scikit-learn>=1.4",
            ],
            # Allowlist: only approved packages may be installed at runtime
            allowed_packages=[
                "pandas", "numpy", "matplotlib", "scipy",
                "scikit-learn", "statsmodels", "plotly", "seaborn",
                "polars", "pyarrow", "openpyxl", "xlrd",
            ],
            denied_packages=["paramiko", "cryptography", "pycurl", "requests"],
        ),

        # ── Lifecycle ──────────────────────────────────────────────────
        session_ttl=3600.0,    # reap idle sessions after 1 hour
        max_sessions=200,
    )


# ── FastAPI integration ────────────────────────────────────────────────────
#
# (fastapi is not a hard dependency; shown here as an embedding example)


try:
    from fastapi import FastAPI, HTTPException
    from pydantic import BaseModel

    app = FastAPI(title="Code Interpreter API")
    runtime = build_production_runtime()

    class RunRequest(BaseModel):
        code: str
        user_id: str
        session_id: str | None = None

    class RunResponse(BaseModel):
        stdout: str
        stderr: str
        result: str | None
        artifact_uris: list[str]
        error: str | None
        duration: float

    @app.on_event("startup")
    async def _startup() -> None:
        runtime.start()

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        runtime.stop()

    @app.post("/run", response_model=RunResponse)
    async def run_code(req: RunRequest) -> RunResponse:
        try:
            # Each user gets a dedicated session; we manage mapping externally
            # (e.g. via Redis → session_id → container_id)
            with runtime.session(
                id=req.session_id,
                metadata={"user_id": req.user_id},
            ) as session:
                result = await session.run_async(req.code)
        except MiddlewareDenied as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except DependencyError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        return RunResponse(
            stdout=result.stdout,
            stderr=result.stderr,
            result=result.result,
            artifact_uris=[a.uri for a in result.artifacts if a.uri],
            error=str(result.error) if result.error else None,
            duration=result.duration,
        )

except ImportError:
    pass  # fastapi not installed; skip the API example


# ── Long-running analysis example ─────────────────────────────────────────


def run_batch_analysis(data_path: str, user_id: str) -> dict[str, Any]:
    """
    Run a multi-step analysis in a persistent session.
    Demonstrates checkpoint/restore for safe long-running jobs.
    """
    runtime = build_production_runtime()
    results: dict[str, Any] = {}

    with runtime:
        with runtime.session(metadata={"user_id": user_id, "job": "batch"}) as session:

            # Step 1: load data
            r = session.run(f"""
import pandas as pd
df = pd.read_parquet("{data_path}")
df.shape
""")
            r.raise_for_error()
            results["shape"] = r.result
            snap = session.checkpoint()   # safe to resume here

            # Step 2: expensive computation
            r = session.run("""
from sklearn.preprocessing import StandardScaler
import numpy as np

numeric = df.select_dtypes("number")
scaler = StandardScaler()
scaled = scaler.fit_transform(numeric)
scaled.mean(axis=0).round(6)
""")
            if not r.ok:
                session.restore(snap)    # roll back on failure
                raise ExecutionError("Scaling failed") from r.error
            results["scaled_means"] = r.result

            # Step 3: produce artifact
            r = session.run("""
import matplotlib.pyplot as plt
fig, ax = plt.subplots(figsize=(8, 4))
ax.hist(scaled.flatten(), bins=50)
ax.set_title("Scaled feature distribution")
plt.tight_layout()
plt.savefig("distribution.png", dpi=150)
""")
            if r.artifacts:
                results["chart_uri"] = r.artifacts[0].uri

    return results
