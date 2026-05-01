from __future__ import annotations

import asyncio
import json
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from marionette.artifacts import ArtifactStore
from marionette.boundary import BoundaryContext, BoundaryMiddleware, BoundaryRequest, BoundaryResult, call_boundary
from marionette.dependencies import DependencyManager
from marionette.results import ErrorInfo, RunResult
from marionette.sandbox import Sandbox
from marionette.tools import ToolContext, ToolRegistry, ToolRequest
from marionette.workflows import WorkflowLibrary


@dataclass(frozen=True, slots=True)
class DenoPyodideExecutor:
    deno_executable: str = "deno"
    deno_dir: Path | None = None
    startup_timeout: float = 120.0

    async def open(
        self,
        *,
        session_id: str,
        sandbox: Sandbox,
        tool_registry: ToolRegistry,
        artifacts: ArtifactStore | None,
        workflows: WorkflowLibrary | None,
        deps: DependencyManager | None,
        boundary_middleware: tuple[BoundaryMiddleware, ...] = (),
    ) -> DenoPyodideSession:
        if shutil.which(self.deno_executable) is None and not Path(self.deno_executable).exists():
            raise RuntimeError(f"Deno executable not found: {self.deno_executable}")
        deno_dir = (self.deno_dir or Path(".deno")).resolve()
        deno_dir.mkdir(parents=True, exist_ok=True)
        runner = Path(__file__).with_name("deno_runner").joinpath("main.ts")
        worker = runner.with_name("worker.ts")
        env = {**os.environ, "DENO_DIR": str(deno_dir)}
        await _run(
            [self.deno_executable, "cache", "--quiet", "--no-check", str(runner), str(worker)],
            env=env,
            timeout=self.startup_timeout,
        )
        process = await asyncio.create_subprocess_exec(
            *self._run_argv(runner, deno_dir, sandbox),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        session = DenoPyodideSession(
            process=process,
            session_id=session_id,
            tool_registry=tool_registry,
            artifacts=artifacts,
            workflows=workflows,
            deps=deps,
            boundary_middleware=tuple(boundary_middleware),
            startup_timeout=self.startup_timeout,
        )
        try:
            manifest = await tool_registry.manifest()
            if workflows is not None:
                manifest["workflows"] = workflows.list()
            response = await session.request({"type": "init", "manifest": manifest}, timeout=self.startup_timeout)
            if response.get("type") != "ready":
                raise RuntimeError(f"Deno worker initialization failed: {response!r}")
        except Exception:
            await session.close()
            raise
        return session

    def _run_argv(self, runner: Path, deno_dir: Path, sandbox: Sandbox) -> list[str]:
        argv = [
            self.deno_executable,
            "run",
            "--quiet",
            "--no-check",
            "--no-prompt",
            "--cached-only",
            "--deny-env",
        ]
        if sandbox.commands == "allow":
            argv.append("--allow-run")
        else:
            argv.append("--deny-run")
        if sandbox.files == "allow":
            argv.extend(["--allow-read", "--allow-write"])
        else:
            argv.extend([f"--allow-read={runner.parent},{deno_dir}", f"--allow-write={deno_dir}"])
        if sandbox.network == "deny":
            argv.append("--deny-net")
        elif sandbox.network == "deps-only":
            argv.append("--allow-net=cdn.jsdelivr.net,pypi.org,files.pythonhosted.org")
        elif sandbox.network == "allow":
            argv.append("--allow-net")
        argv.append(str(runner))
        return argv

    def capabilities(self, sandbox: Sandbox | None = None) -> dict[str, Any]:
        configured = sandbox or Sandbox.locked()
        return {
            "executor": "deno-pyodide",
            "transport": "subprocess-json-rpc",
            "enforced": {
                "files": "allow" if configured.files == "allow" else "deno",
                "network": "allow" if configured.network == "allow" else "deno",
                "commands": "allow" if configured.commands == "allow" else "deno",
                "resources": "timeout",
            },
        }


@dataclass(slots=True)
class DenoPyodideSession:
    process: asyncio.subprocess.Process
    session_id: str
    tool_registry: ToolRegistry
    artifacts: ArtifactStore | None
    workflows: WorkflowLibrary | None
    deps: DependencyManager | None
    boundary_middleware: tuple[BoundaryMiddleware, ...]
    startup_timeout: float

    async def run(self, code: str, *, timeout: float | None) -> RunResult:
        response = await self.request({"type": "exec", "code": code}, timeout=timeout or self.startup_timeout)
        if response.get("type") != "exec.result":
            return RunResult(
                status="error",
                error=ErrorInfo(kind="protocol", message=f"Unexpected Deno response: {response!r}"),
            )
        if response.get("error"):
            return RunResult(
                status="error",
                value=response.get("value"),
                stdout=str(response.get("stdout", "")),
                stderr=str(response.get("stderr", "")),
                error=ErrorInfo(kind="execution", message=str(response["error"]), traceback=str(response["error"])),
            )
        return RunResult(
            status="ok",
            value=response.get("value"),
            stdout=str(response.get("stdout", "")),
            stderr=str(response.get("stderr", "")),
        )

    async def close(self) -> None:
        if self.process.returncode is not None:
            return
        try:
            await self.request({"type": "close"}, timeout=1.0)
        except Exception:
            pass
        if self.process.returncode is None:
            self.process.terminate()
            await self.process.wait()

    async def request(self, payload: dict[str, Any], *, timeout: float | None) -> dict[str, Any]:
        if self.process.stdin is None or self.process.stdout is None:
            raise RuntimeError("Deno process pipes are closed")
        request_id = str(payload.get("id") or uuid4())
        self.process.stdin.write((json.dumps({"id": request_id, **payload}) + "\n").encode())
        await self.process.stdin.drain()

        async def read_loop() -> dict[str, Any]:
            while True:
                line = await self.process.stdout.readline()
                if not line:
                    stderr = b""
                    if self.process.stderr is not None:
                        stderr = await self.process.stderr.read()
                    raise RuntimeError(f"Deno worker exited: {stderr.decode(errors='replace')}")
                message = json.loads(line)
                if message.get("type") == "host.call":
                    await self._host_call(message)
                    continue
                if message.get("id") == request_id:
                    return message

        return await asyncio.wait_for(read_loop(), timeout=timeout)

    async def _host_call(self, message: dict[str, Any]) -> None:
        if self.process.stdin is None:
            raise RuntimeError("Deno process stdin is closed")
        try:
            target = message.get("target")
            method = message.get("method")
            kwargs = dict(message.get("kwargs") or {})
            request = BoundaryRequest(
                target=str(target),
                method=str(method),
                arguments=kwargs,
                request_id=str(message["id"]),
            )
            context = BoundaryContext(caller="interpreter", session_id=self.session_id)
            value = (await call_boundary(self.boundary_middleware, request, context, self._dispatch_host_call)).value
            response = {"id": message["id"], "type": "host.result", "ok": True, "value": value}
        except Exception as exc:
            response = {
                "id": message.get("id", "unknown"),
                "type": "host.result",
                "ok": False,
                "error": {"kind": type(exc).__name__, "message": str(exc)},
            }
        self.process.stdin.write((json.dumps(response) + "\n").encode())
        await self.process.stdin.drain()

    async def _dispatch_host_call(self, request: BoundaryRequest, context: BoundaryContext) -> BoundaryResult:
        if request.target == "tools" and request.method == "call":
            value = await self.tool_registry.call(
                ToolRequest(
                    name=str(request.arguments["name"]),
                    arguments=dict(request.arguments.get("arguments") or {}),
                    request_id=request.request_id,
                ),
                ToolContext(caller=context.caller, session_id=context.session_id),
            )
            return BoundaryResult(value)
        if request.target == "artifacts":
            return BoundaryResult(self._artifact_call(request.method, request.arguments))
        if request.target == "workflows":
            return BoundaryResult(self._workflow_call(request.method, request.arguments))
        if request.target == "deps":
            return BoundaryResult(self._dependency_call(request.method, request.arguments))
        raise ValueError(f"Unsupported host call {request!r}")

    def _artifact_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.artifacts is None:
            raise RuntimeError("No artifact store configured")
        if method == "register":
            return self.artifacts.register(
                str(kwargs["name"]),
                data=kwargs.get("data"),
                description=str(kwargs.get("description") or ""),
                metadata=dict(kwargs.get("metadata") or {}),
            )
        if method == "save":
            return self.artifacts.save(
                str(kwargs["name"]),
                kwargs.get("data"),
                description=str(kwargs.get("description") or ""),
                metadata=dict(kwargs.get("metadata") or {}),
            )
        if method == "load":
            return self.artifacts.load(str(kwargs["name"]))
        if method == "list":
            return self.artifacts.list()
        if method == "search":
            from marionette.runtime import _search_artifacts

            return _search_artifacts(
                self.artifacts.list(),
                str(kwargs.get("query") or ""),
                prefix=str(kwargs["prefix"]) if kwargs.get("prefix") is not None else None,
                metadata=dict(kwargs.get("metadata") or {}),
                limit=int(kwargs["limit"]) if kwargs.get("limit") is not None else None,
            )
        if method == "get":
            return self.artifacts.get(str(kwargs["name"]))
        if method == "exists":
            return self.artifacts.exists(str(kwargs["name"]))
        if method == "delete":
            self.artifacts.delete(str(kwargs["name"]))
            return None
        if method == "export":
            name = str(kwargs["name"])
            metadata = self.artifacts.get(name)
            if metadata is None:
                raise FileNotFoundError(f"Artifact not found: {name}")
            return {**metadata, "data": self.artifacts.load(name)}
        if method == "import":
            record = dict(kwargs["record"])
            name = str(record["name"])
            if self.artifacts.exists(name) and not kwargs.get("overwrite"):
                raise FileExistsError(f"Artifact already exists: {name}")
            return self.artifacts.save(
                name,
                record.get("data"),
                description=str(record.get("description") or ""),
                metadata=dict(record.get("metadata") or {}),
            )
        raise ValueError(f"Unsupported artifact method: {method}")

    def _workflow_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.workflows is None:
            raise RuntimeError("No workflow library configured")
        if method == "create":
            return self.workflows.create(
                name=str(kwargs["name"]),
                source=str(kwargs["source"]),
                description=str(kwargs.get("description") or ""),
                tags=list(kwargs.get("tags") or ()),
            )
        if method == "update":
            return self.workflows.update(
                str(kwargs["name"]),
                source=str(kwargs["source"]) if kwargs.get("source") is not None else None,
                description=str(kwargs["description"]) if kwargs.get("description") is not None else None,
                tags=list(kwargs["tags"]) if kwargs.get("tags") is not None else None,
                expected_version=int(kwargs["expected_version"]) if kwargs.get("expected_version") is not None else None,
            )
        if method == "history":
            return self.workflows.history(str(kwargs["name"]))
        if method == "export":
            return self.workflows.export(
                str(kwargs["name"]),
                version=int(kwargs["version"]) if kwargs.get("version") is not None else None,
            )
        if method == "import":
            return self.workflows.import_workflow(
                dict(kwargs["record"]),
                overwrite=bool(kwargs.get("overwrite")),
            )
        if method == "search":
            return self.workflows.search(str(kwargs["query"]), limit=int(kwargs.get("limit") or 5))
        if method == "get":
            return self.workflows.get(str(kwargs["name"]))
        if method == "list":
            return self.workflows.list()
        if method == "delete":
            return self.workflows.delete(str(kwargs["name"]))
        raise ValueError(f"Unsupported workflow method: {method}")

    def _dependency_call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if self.deps is None:
            if method == "list":
                return []
            raise RuntimeError("No dependency manager configured")
        if method == "list":
            return self.deps.list()
        if method == "status":
            return self.deps.status()
        if method == "add":
            return self.deps.add(str(kwargs["package"]))
        if method == "remove":
            removed = self.deps.remove(str(kwargs["package"]))
            return {
                "removed": [str(kwargs["package"])] if removed else [],
                "not_found": [] if removed else [str(kwargs["package"])],
                "failed": [],
                "removed_from_config": bool(removed),
            }
        raise ValueError(f"Unsupported dependency method: {method}")


async def _run(argv: list[str], *, env: dict[str, str], timeout: float) -> None:
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    if process.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(argv)}\n"
            f"stdout: {stdout.decode(errors='replace')}\n"
            f"stderr: {stderr.decode(errors='replace')}"
        )
