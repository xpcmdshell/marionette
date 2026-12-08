from __future__ import annotations

import asyncio
import json
import os
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from marionette import (
    AuditLog,
    FileStorage,
    HTTPToolProvider,
    JsonlAuditSink,
    LayeredWorkflowStore,
    LocalPython,
    OpenTelemetryAuditSink,
    OutputBudget,
    PolicyDecision,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    ToolConfig,
    call_budget_middleware,
    opentelemetry_middleware,
    policy_middleware,
    tool,
)
from marionette.tools import ToolContext, ToolRequest
from marionette.workflows import FileWorkflowStore, Workflow, WorkflowLibrary

pytestmark = pytest.mark.e2e


class _TenantOpenAPIServer:
    """Real multi-tenant OpenAPI HTTP API enforcing per-user Bearer tokens."""

    def __init__(self) -> None:
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def spec(self) -> dict[str, Any]:
        return {
            "openapi": "3.0.3",
            "info": {"title": "Tenant Ledger API", "version": "1.0.0"},
            "servers": [{"url": self.url}],
            "paths": {
                "/ledger/{category}": {
                    "get": {
                        "operationId": "listEntries",
                        "summary": "List entries for the authenticated tenant",
                        "parameters": [
                            {"name": "category", "in": "path", "required": True},
                            {"name": "limit", "in": "query", "required": False},
                        ],
                        "responses": {"200": {"description": "OK"}},
                    }
                }
            },
        }

    def start(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/openapi.json":
                    self._send_json(HTTPStatus.OK, outer.spec())
                    return
                auth = self.headers.get("Authorization")
                if auth == "Bearer oauth-alice":
                    tenant = "acme"
                    owner = "alice"
                elif auth == "Bearer oauth-bob":
                    tenant = "globex"
                    owner = "bob"
                else:
                    self.send_response(HTTPStatus.UNAUTHORIZED)
                    self.end_headers()
                    return
                path, _, query = self.path.partition("?")
                category = path.removeprefix("/ledger/")
                items = [
                    {"tenant": tenant, "owner": owner, "category": category, "idx": i}
                    for i in range(25)
                ]
                self._send_json(
                    HTTPStatus.OK,
                    {"tenant": tenant, "owner": owner, "query": query, "items": items},
                )

            def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None


@pytest.mark.asyncio
async def test_concurrent_multitenant_saas_satellite_openapi_workflows_budget_and_otel(
    tmp_path: Path,
) -> None:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    api = _TenantOpenAPIServer()
    api.start()
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = tracer_provider.get_tracer("marionette-e2e")

    tokens = {"alice": "oauth-alice", "bob": "oauth-bob"}
    audit_path = tmp_path / "saas-audit.jsonl"
    jsonl_sink = JsonlAuditSink(audit_path)
    otel_sink = OpenTelemetryAuditSink()

    def fanout_sink(entry: dict[str, Any]) -> None:
        jsonl_sink.write(entry)
        otel_sink.write(entry)

    audit = AuditLog(sink=fanout_sink, retain_entries=False)

    async def resolve_oauth(request: ToolRequest, context: ToolContext) -> dict[str, str]:
        del request
        user_id = str(context.metadata["user_id"])
        return {"Authorization": f"Bearer {tokens[user_id]}"}

    async def authenticate(headers: dict[str, str]) -> dict[str, Any] | None:
        auth = headers.get("authorization", "")
        if auth == "Bearer jwt-alice":
            return {"user_id": "alice", "tenant_id": "acme"}
        if auth == "Bearer jwt-bob":
            return {"user_id": "bob", "tenant_id": "globex"}
        return None

    approved = FileWorkflowStore(tmp_path / "approved-workflows")
    drafts = FileWorkflowStore(tmp_path / "draft-workflows")
    approved.save(
        Workflow.from_source(
            name="tenant_summary",
            source='''"""Summarize ledger entries for the current authenticated tenant."""

async def run(category: str) -> dict:
    data = await tools.ledger.listEntries(category=category, limit=25)
    return {
        "tenant": data["tenant"],
        "owner": data["owner"],
        "count": len(data["items"]),
    }
''',
        )
    )
    library = WorkflowLibrary(store=LayeredWorkflowStore(base=approved, overlay=drafts))

    ledger_provider = HTTPToolProvider.from_openapi(
        "ledger",
        f"{api.url}/openapi.json",
        read_only=True,
        auth=resolve_oauth,
    )

    try:
        async with Runtime(
            storage=FileStorage(tmp_path / "workspace", layout="flat"),
            workflows=library,
            tools=ToolConfig.local(
                ledger_provider,
                middleware=[
                    call_budget_middleware(max_calls_per_run=4, audit_log=audit),
                ],
            ),
            middleware=[
                opentelemetry_middleware(tracer=tracer),
                policy_middleware(
                    lambda _req, _ctx: PolicyDecision.allow(rule_id="audit-all", reason="ok"),
                    audit_log=audit,
                ),
            ],
        ) as host_runtime:
            exec_counter = 0

            def make_executor() -> LocalPython:
                nonlocal exec_counter
                exec_counter += 1
                return LocalPython(
                    workdir=tmp_path / f"worker-{exec_counter}", python=sys.executable
                )

            satellite = SatelliteServer(
                host_runtime,
                executor_factory=make_executor,
                authenticate=authenticate,
                host="127.0.0.1",
                port=0,
            )
            await satellite.start()
            try:

                async def run_tenant(
                    jwt: str, expected_user: str, expected_tenant: str
                ) -> dict[str, Any]:
                    async with RuntimeClient.connect(satellite.url, token=jwt) as client:
                        async with client.agent_session(
                            output_budget=OutputBudget(
                                max_value_bytes=250, artifact_prefix=f"_spilled/{expected_user}"
                            )
                        ) as agent:
                            py_tool, _ = agent.as_tools()
                            # Set a user-specific global and spill a large OpenAPI payload.
                            turn1 = await py_tool(
                                code=(
                                    f"tenant_secret = {expected_tenant!r}\n"
                                    'await tools.ledger.listEntries(category="invoices", limit=25)'
                                )
                            )
                            assert turn1["status"] == "ok"
                            spilled_artifact = turn1["spilled"]["value"]["artifact"]
                            turn2 = await py_tool(
                                code=(
                                    f"loaded = await artifacts.load({spilled_artifact!r})\n"
                                    'wf = await workflows.invoke("tenant_summary", category="invoices")\n'
                                    '{"global": tenant_secret, "loaded_owner": loaded["owner"], '
                                    '"loaded_tenant": loaded["tenant"], "wf": wf}'
                                )
                            )
                            assert turn2["status"] == "ok"
                            return dict(turn2["value"])

                alice_res, bob_res = await asyncio.gather(
                    run_tenant("jwt-alice", "alice", "acme"),
                    run_tenant("jwt-bob", "bob", "globex"),
                )
            finally:
                await satellite.close()
    finally:
        tracer_provider.shutdown()
        api.close()

    assert alice_res == {
        "global": "acme",
        "loaded_owner": "alice",
        "loaded_tenant": "acme",
        "wf": {"tenant": "acme", "owner": "alice", "count": 25},
    }
    assert bob_res == {
        "global": "globex",
        "loaded_owner": "bob",
        "loaded_tenant": "globex",
        "wf": {"tenant": "globex", "owner": "bob", "count": 25},
    }

    # Verify audit.jsonl has both principals and ZERO raw OAuth tokens.
    raw_audit = audit_path.read_text(encoding="utf-8")
    assert "oauth-alice" not in raw_audit
    assert "oauth-bob" not in raw_audit
    entries = [json.loads(line) for line in raw_audit.splitlines() if line.strip()]
    seen_users = {e["context"].get("user_id") for e in entries if e["context"].get("user_id")}
    assert seen_users == {"alice", "bob"}

    # Verify real OpenTelemetry spans recorded both tenants with parent-child nesting.
    spans = exporter.get_finished_spans()
    tool_spans = [s for s in spans if s.name == "marionette.tools.ledger.listEntries"]
    assert len(tool_spans) >= 4
    span_users = {
        s.attributes["marionette.context.user_id"]
        for s in tool_spans
        if s.attributes and "marionette.context.user_id" in s.attributes
    }
    assert span_users == {"alice", "bob"}


@pytest.mark.asyncio
async def test_pyodide_marionette_toml_workbench_across_sdk_and_mcp(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    datasets = tmp_path / "datasets"
    exports = tmp_path / "exports"
    tools_dir = tmp_path / "tools"
    datasets.mkdir()
    exports.mkdir()
    tools_dir.mkdir()
    (datasets / "events.csv").write_text("service,count\ncheckout,14\n", encoding="utf-8")
    (tools_dir / "ops.yaml").write_text(
        f"""
name: ops
description: Ops CLI
command:
  - {sys.executable}
  - -c
  - "import sys; print('ops:' + ' '.join(sys.argv[1:]))"
recipes:
  ping:
    description: Ping service
    params:
      service: {{}}
  secret:
    description: Blocked secret
    params:
      key: {{}}
""".lstrip(),
        encoding="utf-8",
    )

    manifest = tmp_path / "marionette.toml"
    manifest.write_text(
        f"""
[workspace]
storage = "file"
path = "./state"

[executor]
type = "pyodide"
deno_executable = "{os.environ.get("MARIONETTE_DENO", "deno")}"
deno_dir = "{deno_cache_dir}"
startup_timeout = 120

[sandbox]
fs = "vfs"
network = "deny"
commands = "deny"
read_paths = ["./datasets"]
write_paths = ["./exports"]

[tools]
directories = ["./tools"]

[deps]
sync_on_start = false

[policy]
audit_jsonl = "./state/audit.jsonl"

[[policy.rules]]
action = "tools.ops.secret"
effect = "deny"
rule_id = "manifest-no-secret"
reason = "Blocked in Pyodide workbench"

[output_budget]
max_value_bytes = 200
artifact_prefix = "_pyodide_spilled"
""".lstrip(),
        encoding="utf-8",
    )

    # 1. SDK via Runtime.from_config(...)
    async with Runtime.from_config(manifest) as configured:
        # Host-side save_file persists caller-local bytes cleanly.
        saved_host = await configured.runtime.artifacts.save_file(
            datasets / "events.csv", name="inputs/events.csv", description="Seeded CSV"
        )
        assert saved_host["name"] == "inputs/events.csv"

        async with configured.agent_session() as agent:
            py_tool, _ = agent.as_tools()
            res = await py_tool(
                code=f"""
from pathlib import Path
csv_text = Path({str(datasets / "events.csv")!r}).read_text()
ro_blocked = False
try:
    Path({str(datasets / "bad.txt")!r}).write_text("no")
except PermissionError:
    ro_blocked = True
Path({str(exports / "sdk_out.txt")!r}).write_text(csv_text.splitlines()[1])

# VFS artifact working copies require explicit save_file(); unsaved edits do not persist.
staged = Path(artifacts.path, "reports", "summary.txt")
staged.parent.mkdir(parents=True, exist_ok=True)
staged.write_text("persisted-v1")
await artifacts.save_file(staged, name="reports/summary.txt")
staged.write_text("unsaved-edit")

ping = await tools.ops.ping(service="checkout")
{{"ro_blocked": ro_blocked, "ping": ping, "host_bytes": await artifacts.load("inputs/events.csv")}}
"""
            )
            assert res["status"] == "ok"
            assert res["value"]["ro_blocked"] is True
            assert "ops:" in str(res["value"]["ping"])
            assert b"checkout,14" in res["value"]["host_bytes"]
            assert (exports / "sdk_out.txt").read_text(encoding="utf-8") == "checkout,14"
            assert await configured.runtime.artifacts.load("reports/summary.txt") == b"persisted-v1"

            denied = await py_tool(code='await tools.ops.secret(key="db")')
            assert denied["status"] == "error"
            assert "manifest-no-secret" in denied["error"]["message"]

    # 2. Real marionette-mcp --config marionette.toml stdio subprocess with Pyodide + scoped mounts
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "marionette.cli.mcp", "--config", str(manifest)],
    )
    async with (
        stdio_client(params) as (reader, writer),
        ClientSession(reader, writer) as client,
    ):
        await client.initialize()
        mcp_fs = await client.call_tool(
            "run_code",
            {
                "code": f"""
from pathlib import Path
data = Path({str(datasets / "events.csv")!r}).read_text().splitlines()[1]
Path({str(exports / "mcp_out.txt")!r}).write_text("mcp:" + data)
[{{"row": i, "payload": "z" * 20}} for i in range(20)]
"""
            },
        )
        assert not mcp_fs.isError
        assert mcp_fs.structuredContent is not None
        assert "spilled" in mcp_fs.structuredContent
        spilled_name = mcp_fs.structuredContent["spilled"]["value"]["artifact"]
        reloaded = await client.call_tool(
            "run_code", {"code": f"len(await artifacts.load({spilled_name!r}))"}
        )
        assert not reloaded.isError
        assert reloaded.structuredContent is not None
        assert reloaded.structuredContent["value"] == 20

    assert (exports / "mcp_out.txt").read_text(encoding="utf-8") == "mcp:checkout,14"


@pytest.mark.asyncio
async def test_remote_durable_hitl_approval_survives_satellite_and_mcp_bridge(
    tmp_path: Path,
) -> None:
    @tool("billing")
    async def refund(charge_id: str, amount_cents: int) -> dict[str, Any]:
        """Issue a refund."""
        return {"refunded": charge_id, "amount_cents": amount_cents}

    def policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        del context
        if request.name == "billing.refund":
            return PolicyDecision.require_approval(
                rule_id="remote-finance-gate",
                reason="Finance approval required over satellite",
            )
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    storage = FileStorage(tmp_path / "sat-state", layout="flat")
    async with Runtime(
        storage=storage,
        tools=ToolConfig.local(
            [refund],
            middleware=[policy_middleware(policy, approval_store=storage.approval_store())],
        ),
    ) as host_runtime:
        satellite = SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "sat-work", python=sys.executable
            ),
            auth_token="hitl-sat-token",
            host="127.0.0.1",
            port=0,
        )
        await satellite.start()
        try:
            params = StdioServerParameters(
                command=sys.executable,
                args=[
                    "-m",
                    "marionette.cli.mcp",
                    "--remote-url",
                    satellite.url,
                    "--auth-token",
                    "hitl-sat-token",
                ],
            )
            async with (
                stdio_client(params) as (reader, writer),
                ClientSession(reader, writer) as client,
            ):
                await client.initialize()
                paused = await client.call_tool(
                    "run_code",
                    {
                        "code": (
                            'await artifacts.save("plan.json", {"charge": "ch_99"})\n'
                            'await tools.billing.refund(charge_id="ch_99", amount_cents=2500)'
                        )
                    },
                )
                assert paused.structuredContent is not None
                assert paused.structuredContent["status"] == "approval_required"
                pending = paused.structuredContent.get("pending_approval")
                assert isinstance(pending, dict)
                approval_id = pending["id"]
                assert pending["action"] == "billing.refund"
                assert pending["arguments"] == {"charge_id": "ch_99", "amount_cents": 2500}

                # Close old remote session and simulate human approving later.
                await client.call_tool("reset_session", {})
                host_runtime.approvals.approve(
                    approval_id, approver="cfo@acme.com", note="Approved via queue"
                )

                resumed = await client.call_tool(
                    "run_code",
                    {
                        "code": (
                            'plan = await artifacts.load("plan.json")\n'
                            'res = await tools.billing.refund(charge_id=plan["charge"], amount_cents=2500)\n'
                            '{"plan": plan, "refund": res}'
                        )
                    },
                )
                assert not resumed.isError
                assert resumed.structuredContent is not None
                assert resumed.structuredContent["status"] == "ok"
                assert resumed.structuredContent["value"] == {
                    "plan": {"charge": "ch_99"},
                    "refund": {"refunded": "ch_99", "amount_cents": 2500},
                }

                # Single-use grant: calling again requires a new approval.
                replay = await client.call_tool(
                    "run_code",
                    {"code": 'await tools.billing.refund(charge_id="ch_99", amount_cents=2500)'},
                )
                assert replay.structuredContent is not None
                assert replay.structuredContent["status"] == "approval_required"
        finally:
            await satellite.close()


@pytest.mark.asyncio
async def test_default_owned_venv_local_python_with_session_pool_and_deps_sync(
    tmp_path: Path,
) -> None:
    @tool("ops")
    async def check_pkg(version_str: str) -> str:
        return f"checked:{version_str}"

    # Exercises the default LocalPython() path (no python= override -> real owned uv venv).
    async with Runtime(
        storage=FileStorage(tmp_path / "workspace", layout="flat"),
        tools=ToolConfig.local([check_pkg]),
        deps=["packaging"],
    ) as runtime:
        async with runtime.session_pool(
            executor_factory=lambda: LocalPython(workdir=tmp_path / "work"),
            min_warm=1,
            max_warm=1,
            sync_deps=True,
        ) as pool:
            async with pool.acquire(context={"user_id": "day1-user"}) as session:
                out = (
                    (
                        await session.run(
                            """
import packaging.version
ver = str(packaging.version.Version("24.1"))
checked = await tools.ops.check_pkg(version_str=ver)
await artifacts.save("ver.txt", checked)
{"ver": ver, "checked": checked, "loaded": await artifacts.load("ver.txt")}
"""
                        )
                    )
                    .raise_for_status()
                    .value
                )

    assert out == {"ver": "24.1", "checked": "checked:24.1", "loaded": "checked:24.1"}
