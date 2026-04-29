from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
import threading
from collections.abc import Callable
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from marionette import (
    CLICommand,
    CLIToolProvider,
    CodeRuntime,
    FileStorage,
    HTTPEndpoint,
    HTTPToolProvider,
    LocalSubprocessExecutor,
    PythonToolProvider,
    RedisStorage,
    RemoteSatelliteExecutor,
    Sandbox,
    SatelliteServer,
    Storage,
)


INCIDENTS = [
    {"id": "INC-100", "service": "checkout", "severity": "sev1", "minutes": 42, "summary": "payment API saturation"},
    {"id": "INC-101", "service": "checkout", "severity": "sev2", "minutes": 18, "summary": "cart cache misses"},
    {"id": "INC-102", "service": "search", "severity": "sev2", "minutes": 25, "summary": "index lag"},
    {"id": "INC-103", "service": "checkout", "severity": "sev1", "minutes": 33, "summary": "retry storm"},
]


def fetch_incidents() -> list[dict[str, Any]]:
    """Return recent incidents for the example incident-analysis task."""
    return list(INCIDENTS)


@dataclass(slots=True)
class ExampleResources:
    runtime: CodeRuntime
    storage: Storage | None
    audit_log: list[dict[str, Any]]
    runbook_server: RunbookServer | None
    satellite: SatelliteServer | None = None


def make_audit_middleware(audit_log: list[dict[str, Any]]) -> Callable[[Any, Any, Any], Any]:
    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        audit_log.append({"tool": request.name, "arguments": request.arguments, "caller": context.caller})
        return await call_next(request, context)

    return middleware


def make_tool_providers(runbook_url: str) -> list[Any]:
    return [
        PythonToolProvider(
            namespace="incidents",
            description="Incident data from the on-call system",
            functions={"fetch_recent": fetch_incidents},
            tags=("incident", "python-provider"),
        ),
        CLIToolProvider(
            namespace="text",
            description="Small text utilities exposed through a CLI provider",
            commands={
                "slugify": CLICommand(
                    argv=(
                        sys.executable,
                        "-c",
                        (
                            "import argparse,re;"
                            "p=argparse.ArgumentParser();"
                            "p.add_argument('--text', required=True);"
                            "a=p.parse_args();"
                            "print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
                        ),
                    ),
                    parameters=("text",),
                    required=("text",),
                    description="Convert text to a URL-safe slug.",
                )
            },
        ),
        HTTPToolProvider(
            namespace="runbooks",
            description="Runbook lookup exposed through an HTTP provider",
            base_url=runbook_url,
            endpoints=[
                HTTPEndpoint(
                    name="get",
                    method="GET",
                    path="/runbooks/{service}",
                    parameters=("service",),
                    required=("service",),
                    description="Fetch the runbook for a service.",
                )
            ],
        ),
    ]


@dataclass(slots=True)
class RunbookServer:
    _server: ThreadingHTTPServer | None = None
    _thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("Runbook server is not started")
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    async def start(self) -> None:
        if self._server is not None:
            return

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                match = re.fullmatch(r"/runbooks/([A-Za-z0-9_-]+)", self.path)
                if not match:
                    self.send_response(HTTPStatus.NOT_FOUND)
                    self.end_headers()
                    return
                service = match.group(1)
                payload = {
                    "service": service,
                    "owner": "payments-platform" if service == "checkout" else "search-platform",
                    "first_steps": ["check error budget", "page service owner", "inspect recent deploys"],
                }
                data = json.dumps(payload).encode()
                self.send_response(HTTPStatus.OK)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    async def close(self) -> None:
        if self._server is not None:
            await asyncio.to_thread(self._server.shutdown)
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2)
            self._thread = None


async def build_resources(
    *,
    workspace: Path,
    satellite: bool,
    satellite_url: str | None = None,
    auth_token: str | None = None,
    redis_url: str | None = None,
    redis_client: Any | None = None,
    redis_prefix: str = "marionette",
    workspace_id: str = "copilot-sdk-agent",
) -> ExampleResources:
    if satellite and satellite_url is not None:
        raise ValueError("satellite and satellite_url are mutually exclusive")
    if redis_url is not None and redis_client is not None:
        raise ValueError("redis_url and redis_client are mutually exclusive")
    audit_log: list[dict[str, Any]] = []

    if satellite_url is not None:
        runtime = CodeRuntime(
            executor=RemoteSatelliteExecutor(base_url=satellite_url, auth_token=auth_token),
            sandbox=Sandbox.locked(),
        )
        return ExampleResources(runtime=runtime, storage=None, audit_log=audit_log, runbook_server=None)

    storage: Storage
    if redis_url is not None or redis_client is not None:
        storage = RedisStorage(
            url=redis_url,
            client=redis_client,
            prefix=redis_prefix,
            workspace_id=workspace_id,
            allow_runtime_deps=True,
        )
    else:
        storage = FileStorage(workspace / "storage", workspace_id=workspace_id, allow_runtime_deps=True)
    storage.dependency_store().add("packaging")

    runbooks = RunbookServer()
    await runbooks.start()

    providers = make_tool_providers(runbooks.url)

    if satellite:
        server = SatelliteServer(
            runtime_factory=lambda session_id: CodeRuntime(
                executor=LocalSubprocessExecutor(workdir=workspace / "satellite-work" / session_id, venv="none"),
                sandbox=Sandbox.locked(),
                storage=storage,
                tools=providers,
                middleware=[make_audit_middleware(audit_log)],
            ),
            auth_token="marionette-example",
            max_timeout=60.0,
        )
        await server.start()
        runtime = CodeRuntime(
            executor=RemoteSatelliteExecutor(base_url=server.url, auth_token="marionette-example"),
            sandbox=Sandbox.locked(),
        )
        return ExampleResources(runtime=runtime, storage=storage, audit_log=audit_log, runbook_server=runbooks, satellite=server)

    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=workspace / "work", venv="none"),
        sandbox=Sandbox.locked(),
        storage=storage,
        tools=providers,
        middleware=[make_audit_middleware(audit_log)],
    )
    return ExampleResources(runtime=runtime, storage=storage, audit_log=audit_log, runbook_server=runbooks)


async def serve_example_satellite(
    *,
    workspace: Path,
    host: str,
    port: int,
    auth_token: str | None,
    insecure_local_dev: bool,
    redis_url: str | None,
    redis_prefix: str,
    workspace_id: str,
) -> None:
    token = auth_token or (None if insecure_local_dev else _env_auth_token())
    if token is None and not insecure_local_dev:
        raise SystemExit("--auth-token or MARIONETTE_AUTH_TOKEN is required unless --insecure-local-dev is set")
    if token is not None and insecure_local_dev:
        raise SystemExit("--auth-token and --insecure-local-dev are mutually exclusive")

    resources = await build_resources(
        workspace=workspace,
        satellite=False,
        redis_url=redis_url,
        redis_prefix=redis_prefix,
        workspace_id=workspace_id,
    )
    providers = make_tool_providers(resources.runbook_server.url if resources.runbook_server is not None else "")
    server = SatelliteServer(
        runtime_factory=lambda session_id: CodeRuntime(
            executor=LocalSubprocessExecutor(workdir=workspace / "satellite-work" / session_id, venv="none"),
            sandbox=Sandbox.locked(),
            storage=resources.storage,
            tools=providers,
            middleware=[make_audit_middleware(resources.audit_log)],
        ),
        auth_token=token,
        host=host,
        port=port,
        max_timeout=60.0,
        health_metadata={
            "example": "copilot-sdk-agent",
            "storage": "redis" if redis_url is not None else "file",
            "workspace_id": workspace_id,
            "auth": "disabled-local-dev" if insecure_local_dev else "bearer-token",
        },
    )
    await server.start()
    try:
        await asyncio.Event().wait()
    finally:
        await server.close()
        await resources.runtime.close()
        if resources.runbook_server is not None:
            await resources.runbook_server.close()
        if resources.storage is not None and hasattr(resources.storage, "close"):
            resources.storage.close()


def _env_auth_token() -> str | None:
    return _env("MARIONETTE_AUTH_TOKEN")


def _env(name: str) -> str | None:
    import os

    return os.environ.get(name)


INCIDENT_TASK = """
Use the marionette_python tool to solve this as real code, not prose:

1. Fetch recent incidents from the host-mediated incidents tool.
2. Fetch the checkout runbook from the host-mediated HTTP runbooks tool.
3. Use the CLI text.slugify tool to create an artifact-safe report slug.
4. Inspect configured dependencies with deps.list().
5. Save the raw incidents and a final report as artifacts.
6. Create a reusable workflow named incident_digest that loads the saved raw incident artifact
   and returns a summary for a requested service.
7. Invoke the generated workflow binding for checkout.
8. Return a concise final answer containing the worst service, total minutes by service,
   runbook owner, workflow result, artifact names, configured deps, and evidence that
   Marionette events were emitted.
"""


MARIONETTE_SOLUTION_CODE = r'''
incidents = await tools.incidents.fetch_recent()
runbook = await tools.runbooks.get(service="checkout")
slug = await tools.text.slugify(text="Checkout Incident Digest")
configured_deps = await deps.list()

totals = {}
sev1_counts = {}
for incident in incidents:
    service = incident["service"]
    totals[service] = totals.get(service, 0) + incident["minutes"]
    sev1_counts[service] = sev1_counts.get(service, 0) + (1 if incident["severity"] == "sev1" else 0)

worst_service = max(totals, key=lambda service: (sev1_counts[service], totals[service]))
raw_artifact = f"{slug}-raw.json"
report_artifact = f"{slug}-report.json"
await artifacts.save(raw_artifact, incidents, description="Raw incidents fetched by the Copilot SDK Marionette example")

await workflows.create(
    name="incident_digest",
    source=f"""async def run(service: str) -> dict:
    incidents = await artifacts.load({raw_artifact!r})
    selected = [incident for incident in incidents if incident["service"] == service]
    return {{
        "service": service,
        "count": len(selected),
        "minutes": sum(incident["minutes"] for incident in selected),
        "sev1": sum(1 for incident in selected if incident["severity"] == "sev1"),
    }}
""",
    description="Summarize saved incident data for one service",
    tags=["incident", "example"],
)
workflow_result = await workflows.incident_digest(service="checkout")

report = {
    "worst_service": worst_service,
    "total_minutes_by_service": totals,
    "sev1_by_service": sev1_counts,
    "runbook_owner": runbook["owner"],
    "workflow_result": workflow_result,
    "artifacts": [raw_artifact, report_artifact],
    "configured_deps": configured_deps,
}
await artifacts.save(report_artifact, report, description="Final incident digest report")
report
'''


async def run_smoke(resources: ExampleResources) -> dict[str, Any]:
    tool = resources.runtime.as_tool(name="marionette_python", timeout=60.0)
    async with tool:
        result = await tool(code=MARIONETTE_SOLUTION_CODE)
    report = dict(result["value"])
    report["marionette_event_kinds"] = [event["kind"] for event in result["events"]]
    report["audit_log"] = resources.audit_log
    return report


async def run_copilot(resources: ExampleResources, *, model: str) -> None:
    try:
        from copilot import CopilotClient, define_tool
        from copilot.generated.session_events import AssistantMessageDeltaData, SessionIdleData, ToolExecutionStartData
        from copilot.session import PermissionHandler
        from copilot.tools import ToolResult
        from pydantic import BaseModel
    except ImportError as exc:
        raise SystemExit(
            "Copilot SDK example requires the copilot extra: "
            "uv run --extra copilot python examples/copilot_sdk_agent/agent.py"
        ) from exc

    class MarionettePythonParams(BaseModel):
        code: str
        timeout: float | None = None

    tool = resources.runtime.as_tool(name="marionette_python", timeout=60.0)

    @define_tool(
        name="marionette_python",
        description=(
            "Execute Python in Marionette. Use this for all data fetching, host tools, "
            "artifacts, workflows, dependencies, and report generation."
        ),
        skip_permission=True,
    )
    async def marionette_python(params: MarionettePythonParams) -> ToolResult:
        result = await tool(code=params.code, timeout=params.timeout)
        return ToolResult(
            text_result_for_llm=json.dumps(result, indent=2, sort_keys=True),
            result_type="success" if result["status"] == "ok" else "failure",
            error=None if result["error"] is None else json.dumps(result["error"]),
            session_log=f"Marionette run status={result['status']} events={len(result['events'])}",
            tool_telemetry={"marionette_event_count": len(result["events"])},
        )

    async with tool:
        async with CopilotClient() as client:
            async with await client.create_session(
                on_permission_request=PermissionHandler.approve_all,
                model=model,
                streaming=True,
                tools=[marionette_python],
            ) as session:
                done = asyncio.Event()

                def on_event(event: Any) -> None:
                    match event.data:
                        case AssistantMessageDeltaData() as data:
                            sys.stdout.write(data.delta_content or "")
                            sys.stdout.flush()
                        case ToolExecutionStartData() as data:
                            print(f"\n[copilot tool call: {data.tool_name}]\n", flush=True)
                        case SessionIdleData():
                            done.set()

                session.on(on_event)
                await session.send(INCIDENT_TASK)
                await done.wait()


async def async_main() -> None:
    parser = argparse.ArgumentParser(description="Run a Copilot SDK agent backed by Marionette.")
    parser.add_argument("--workspace", type=Path, default=Path(".marionette-copilot-example"))
    parser.add_argument("--model", default="gpt-5")
    parser.add_argument("--satellite", action="store_true", help="Run Marionette behind an authenticated HTTP satellite.")
    parser.add_argument("--satellite-url", help="Connect to an already-running Copilot example satellite.")
    parser.add_argument("--auth-token", help="Bearer token for --satellite-url or --serve-satellite. Defaults to MARIONETTE_AUTH_TOKEN.")
    parser.add_argument("--serve-satellite", action="store_true", help="Run the Copilot example satellite server and wait forever.")
    parser.add_argument("--host", default="127.0.0.1", help="Host for --serve-satellite.")
    parser.add_argument("--port", type=int, default=8765, help="Port for --serve-satellite.")
    parser.add_argument("--insecure-local-dev", action="store_true", help="Disable satellite auth for local development only.")
    parser.add_argument("--redis-url", help="Use Redis for persistent Marionette artifacts, workflows, deps, and vectors.")
    parser.add_argument("--redis-prefix", help="Redis key prefix for Marionette storage.")
    parser.add_argument("--workspace-id", help="Persistent Marionette workspace ID.")
    parser.add_argument("--smoke", action="store_true", help="Run the deterministic Marionette tool smoke path without Copilot.")
    args = parser.parse_args()

    auth_token = args.auth_token or _env_auth_token()
    redis_url = args.redis_url or _env("MARIONETTE_REDIS_URL")
    redis_prefix = args.redis_prefix or _env("MARIONETTE_REDIS_PREFIX") or "marionette"
    workspace_id = args.workspace_id or _env("MARIONETTE_WORKSPACE_ID") or "copilot-sdk-agent"
    if args.serve_satellite:
        await serve_example_satellite(
            workspace=args.workspace,
            host=args.host,
            port=args.port,
            auth_token=auth_token,
            insecure_local_dev=args.insecure_local_dev,
            redis_url=redis_url,
            redis_prefix=redis_prefix,
            workspace_id=workspace_id,
        )
        return

    resources = await build_resources(
        workspace=args.workspace,
        satellite=args.satellite,
        satellite_url=args.satellite_url,
        auth_token=auth_token,
        redis_url=redis_url,
        redis_prefix=redis_prefix,
        workspace_id=workspace_id,
    )
    try:
        if args.smoke:
            print(json.dumps(await run_smoke(resources), indent=2, sort_keys=True))
        else:
            await run_copilot(resources, model=args.model)
    finally:
        await resources.runtime.close()
        if resources.satellite is not None:
            await resources.satellite.close()
        if resources.runbook_server is not None:
            await resources.runbook_server.close()
        if resources.storage is not None and hasattr(resources.storage, "close"):
            resources.storage.close()


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
