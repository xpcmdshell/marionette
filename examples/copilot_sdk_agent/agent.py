import argparse
import asyncio
import json
import os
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
    FileStorage,
    HTTPEndpoint,
    HTTPToolProvider,
    LocalPython,
    PythonToolProvider,
    RedisStorage,
    RemotePython,
    Runtime,
    RuntimeClient,
    SatelliteServer,
)
from marionette.results import collect_events

INCIDENTS = [
    {
        "id": "INC-100",
        "service": "checkout",
        "severity": "sev1",
        "minutes": 42,
        "summary": "payment API saturation",
    },
    {
        "id": "INC-101",
        "service": "checkout",
        "severity": "sev2",
        "minutes": 18,
        "summary": "cart cache misses",
    },
    {
        "id": "INC-102",
        "service": "search",
        "severity": "sev2",
        "minutes": 25,
        "summary": "index lag",
    },
    {
        "id": "INC-103",
        "service": "checkout",
        "severity": "sev1",
        "minutes": 33,
        "summary": "retry storm",
    },
]


async def fetch_incidents() -> list[dict[str, Any]]:
    """Return recent incidents for the example incident-analysis task."""
    return list(INCIDENTS)


@dataclass(slots=True)
class ExampleResources:
    runtime: Runtime
    storage: Any
    audit_log: list[dict[str, Any]]
    runbook_server: "RunbookServer"
    executor_factory: Callable[[], Any]

    async def close(self) -> None:
        await self.runbook_server.close()
        close = getattr(self.storage, "close", None)
        if close is not None:
            close()


def make_audit_middleware(audit_log: list[dict[str, Any]]) -> Callable[[Any, Any, Any], Any]:
    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        audit_log.append(
            {
                "tool": request.name,
                "arguments": dict(request.arguments),
                "caller": context.caller,
            }
        )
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
                    "first_steps": [
                        "check error budget",
                        "page service owner",
                        "inspect recent deploys",
                    ],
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
    auth_token: str | None,
    redis_url: str | None,
    redis_prefix: str,
    workspace_id: str,
    worker_url: str | None = None,
) -> ExampleResources:
    # Validate configuration before allocating any server or storage so an
    # invalid combination cannot leave partial startup behind.
    if worker_url is not None and auth_token is None:
        raise ValueError("--auth-token or MARIONETTE_AUTH_TOKEN is required with --worker-url")

    audit_log: list[dict[str, Any]] = []
    runbooks = RunbookServer()
    storage: Any = None
    try:
        await runbooks.start()
        if redis_url is not None:
            storage = RedisStorage(
                url=redis_url,
                prefix=redis_prefix,
                workspace_id=workspace_id,
                allow_runtime_deps=True,
            )
        else:
            storage = FileStorage(workspace / "storage", allow_runtime_deps=True)

        runtime = Runtime(
            storage=storage,
            tools=make_tool_providers(runbooks.url),
            tool_middleware=[make_audit_middleware(audit_log)],
        )
    except BaseException:
        await runbooks.close()
        close = getattr(storage, "close", None)
        if close is not None:
            close()
        raise

    if worker_url is None:

        def executor_factory():
            return LocalPython(workdir=workspace / "work", python=sys.executable)
    else:

        def executor_factory():
            return RemotePython(worker_url, token=auth_token)

    return ExampleResources(
        runtime=runtime,
        storage=storage,
        audit_log=audit_log,
        runbook_server=runbooks,
        executor_factory=executor_factory,
    )


async def serve_example_satellite(
    *,
    workspace: Path,
    host: str,
    port: int,
    auth_token: str | None,
    redis_url: str | None,
    redis_prefix: str,
    workspace_id: str,
) -> None:
    if auth_token is None:
        raise SystemExit("--auth-token or MARIONETTE_AUTH_TOKEN is required with --serve-satellite")

    resources = await build_resources(
        workspace=workspace,
        auth_token=auth_token,
        redis_url=redis_url,
        redis_prefix=redis_prefix,
        workspace_id=workspace_id,
    )
    server: SatelliteServer | None = None
    try:
        async with resources.runtime:
            server = SatelliteServer(
                resources.runtime,
                executor_factory=lambda: LocalPython(python=sys.executable),
                auth_token=auth_token,
                host=host,
                port=port,
            )
            await server.start()
            print(server.url, flush=True)
            await asyncio.Event().wait()
    finally:
        if server is not None:
            await server.close()
        await resources.close()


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
   runbook owner, workflow result, artifact names, configured deps, and event evidence.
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


async def run_smoke(session: Any, audit_log: list[dict[str, Any]]) -> dict[str, Any]:
    events = []
    async with session.stream(MARIONETTE_SOLUTION_CODE, timeout=60.0) as stream:
        async for event in stream:
            events.append(event)
    result = collect_events(events)
    if result.status != "ok":
        raise RuntimeError(result.error.message if result.error else "Marionette smoke run failed")
    report = dict(result.value)
    report["marionette_event_kinds"] = [event.kind for event in result.events]
    report["audit_log"] = audit_log
    return report


def copilot_turn_failure(data: Any) -> str | None:
    """Return a failure message for terminal errors, or None when no error is reported.

    Uses only the public SDK event fields (SessionErrorData, SessionShutdownData,
    SessionIdleData), so a shutdown that would otherwise wait for idle forever
    becomes a meaningful, reported failure.
    """
    error_type = getattr(data, "error_type", None)
    if error_type is not None:
        return f"Copilot session error ({error_type}): {data.message}"
    shutdown_type = getattr(data, "shutdown_type", None)
    if shutdown_type is not None:
        reason = getattr(data, "error_reason", None) or "no reason reported"
        if getattr(shutdown_type, "value", shutdown_type) == "error":
            return f"Copilot session shut down with an error: {reason}"
        return f"Copilot session shut down before the turn completed: {reason}"
    if getattr(data, "aborted", None):
        return "Copilot turn was aborted before the agent finished"
    return None


async def run_copilot(session: Any, *, model: str) -> None:
    try:
        from copilot import CopilotClient, define_tool
        from copilot.generated.session_events import (
            AssistantMessageDeltaData,
            SessionErrorData,
            SessionIdleData,
            SessionShutdownData,
            ToolExecutionStartData,
        )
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

    # The host owns the execution deadline: as_tool applies its 60-second default
    # and the tool input accepts only code. include_events is the deliberate
    # opt-in; this adapter reports the event count as tool telemetry.
    tool = session.as_tool(
        name="marionette_python",
        description=(
            "Execute Python in Marionette. Use this for all data fetching, host tools, "
            "artifacts, workflows, dependencies, and report generation."
        ),
        include_events=True,
    )

    @define_tool(
        name="marionette_python",
        description=tool.description,
        skip_permission=True,
    )
    async def marionette_python(params: MarionettePythonParams) -> ToolResult:
        result = await tool(code=params.code)
        return ToolResult(
            text_result_for_llm=json.dumps(result, indent=2, sort_keys=True),
            result_type="success" if result["status"] == "ok" else "failure",
            error=None if result["error"] is None else json.dumps(result["error"]),
            session_log=f"Marionette run status={result['status']} events={len(result['events'])}",
            tool_telemetry={"marionette_event_count": len(result["events"])},
        )

    async with CopilotClient() as client:
        async with await client.create_session(
            on_permission_request=PermissionHandler.approve_all,
            model=model,
            streaming=True,
            tools=[marionette_python],
        ) as copilot_session:
            done = asyncio.Event()
            failure: str | None = None

            def on_event(event: Any) -> None:
                nonlocal failure
                if done.is_set():
                    return
                match event.data:
                    case AssistantMessageDeltaData() as data:
                        sys.stdout.write(data.delta_content or "")
                        sys.stdout.flush()
                    case ToolExecutionStartData() as data:
                        print(f"\n[copilot tool call: {data.tool_name}]\n", flush=True)
                    case SessionErrorData() as data:
                        failure = copilot_turn_failure(data)
                        done.set()
                    case SessionShutdownData() as data:
                        failure = copilot_turn_failure(data)
                        done.set()
                    case SessionIdleData() as data:
                        failure = copilot_turn_failure(data)
                        done.set()

            copilot_session.on(on_event)
            await copilot_session.send(INCIDENT_TASK)
            await done.wait()

            if failure is not None:
                raise RuntimeError(failure)


async def run_runtime(
    runtime: Runtime,
    *,
    executor_factory: Callable[[], Any],
    smoke: bool,
    model: str,
    audit_log: list[dict[str, Any]],
) -> None:
    async with runtime.session(executor=executor_factory(), timeout=60.0) as session:
        if smoke:
            print(json.dumps(await run_smoke(session, audit_log), indent=2, sort_keys=True))
        else:
            await run_copilot(session, model=model)


async def run_client(client: RuntimeClient, *, smoke: bool, model: str) -> None:
    async with client.session(timeout=60.0) as session:
        if smoke:
            print(json.dumps(await run_smoke(session, []), indent=2, sort_keys=True))
        else:
            await run_copilot(session, model=model)


def _env(name: str) -> str | None:
    return os.environ.get(name)


async def async_main() -> None:
    parser = argparse.ArgumentParser(description="Run a Copilot SDK agent backed by Marionette.")
    parser.add_argument("--workspace", type=Path, default=Path(".marionette-copilot-example"))
    parser.add_argument("--model", default="gpt-5")
    parser.add_argument("--remote-url", help="Connect to a hosted RuntimeClient.")
    parser.add_argument("--worker-url", help="Use RemotePython against a SatelliteServer worker.")
    parser.add_argument(
        "--auth-token", help="Bearer token for --remote-url, --worker-url, or --serve-satellite."
    )
    parser.add_argument(
        "--serve-satellite",
        action="store_true",
        help="Serve this example's Runtime and worker endpoints.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Host for --serve-satellite.")
    parser.add_argument("--port", type=int, default=8765, help="Port for --serve-satellite.")
    parser.add_argument(
        "--redis-url", help="Use Redis for persistent artifacts, workflows, deps, and vectors."
    )
    parser.add_argument("--redis-prefix", help="Redis key prefix.")
    parser.add_argument("--workspace-id", help="Persistent workspace ID.")
    parser.add_argument(
        "--smoke", action="store_true", help="Run the deterministic path without Copilot."
    )
    args = parser.parse_args()

    if (
        sum(value is not None for value in (args.remote_url, args.worker_url))
        + int(args.serve_satellite)
        > 1
    ):
        parser.error("--remote-url, --worker-url, and --serve-satellite are mutually exclusive")

    auth_token = args.auth_token or _env("MARIONETTE_AUTH_TOKEN")
    redis_url = args.redis_url or _env("MARIONETTE_REDIS_URL")
    redis_prefix = args.redis_prefix or _env("MARIONETTE_REDIS_PREFIX") or "marionette"
    workspace_id = args.workspace_id or _env("MARIONETTE_WORKSPACE_ID") or "copilot-sdk-agent"

    if args.serve_satellite:
        await serve_example_satellite(
            workspace=args.workspace,
            host=args.host,
            port=args.port,
            auth_token=auth_token,
            redis_url=redis_url,
            redis_prefix=redis_prefix,
            workspace_id=workspace_id,
        )
        return

    if args.remote_url:
        if auth_token is None:
            parser.error("--auth-token or MARIONETTE_AUTH_TOKEN is required with --remote-url")
        async with RuntimeClient.connect(args.remote_url, token=auth_token) as client:
            await run_client(client, smoke=args.smoke, model=args.model)
        return

    resources = await build_resources(
        workspace=args.workspace,
        auth_token=auth_token,
        redis_url=redis_url,
        redis_prefix=redis_prefix,
        workspace_id=workspace_id,
        worker_url=args.worker_url,
    )
    try:
        async with resources.runtime:
            await run_runtime(
                resources.runtime,
                executor_factory=resources.executor_factory,
                smoke=args.smoke,
                model=args.model,
                audit_log=resources.audit_log,
            )
    finally:
        await resources.close()


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
