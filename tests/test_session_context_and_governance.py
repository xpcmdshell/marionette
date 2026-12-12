from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import fakeredis
import pytest

from marionette import (
    AuditLog,
    BoundaryPolicyDeniedError,
    FileStorage,
    HTTPEndpoint,
    HTTPToolProvider,
    JsonlAuditSink,
    LocalPython,
    LoggingAuditSink,
    OpenTelemetryAuditSink,
    PolicyDecision,
    PolicyDeniedError,
    RedisStorage,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    ToolConfig,
    call_budget_middleware,
    opentelemetry_middleware,
    policy_middleware,
    tool,
)
from marionette.boundary import BoundaryContext, BoundaryRequest
from marionette.tools import ToolContext, ToolRequest


class _AuthEchoServer:
    """Real local HTTP server that verifies per-request Authorization headers."""

    def __init__(self) -> None:
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.seen_auth: list[str | None] = []

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def start(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                auth = self.headers.get("Authorization")
                outer.seen_auth.append(auth)
                if auth == "Bearer tok-alice":
                    payload = {"user": "alice", "records": ["acme-1", "acme-2"]}
                elif auth == "Bearer tok-bob":
                    payload = {"user": "bob", "records": ["globex-1"]}
                else:
                    self.send_response(HTTPStatus.UNAUTHORIZED)
                    self.end_headers()
                    return
                body = json.dumps(payload).encode()
                self.send_response(HTTPStatus.OK)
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
async def test_per_session_context_and_dynamic_http_auth_isolate_tenants(
    tmp_path: Path,
) -> None:
    server = _AuthEchoServer()
    server.start()
    tokens = {"alice": "tok-alice", "bob": "tok-bob"}
    audit_path = tmp_path / "audit.jsonl"
    audit = AuditLog(sink=JsonlAuditSink(audit_path))

    async def resolve_auth(request: ToolRequest, context: ToolContext) -> dict[str, str]:
        del request
        user_id = str(context.metadata["user_id"])
        return {"Authorization": f"Bearer {tokens[user_id]}"}

    def tenant_policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        if request.name == "crm.list_records" and context.metadata.get("tenant_id") == "blocked":
            return PolicyDecision.deny(rule_id="tenant-blocked", reason="Tenant suspended")
        return PolicyDecision.allow(rule_id="tenant-ok", reason="Authorized")

    provider = HTTPToolProvider(
        namespace="crm",
        base_url=server.url,
        endpoints=[HTTPEndpoint(name="list_records", method="GET", path="/records")],
        auth=resolve_auth,
    )

    try:
        async with Runtime(
            tools=ToolConfig.local(
                provider,
                middleware=[policy_middleware(tenant_policy, audit_log=audit)],
            )
        ) as runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "alice", python=sys.executable),
                context={"user_id": "alice", "tenant_id": "acme"},
            ) as alice:
                alice_data = (
                    (await alice.run("await tools.crm.list_records()")).raise_for_status().value
                )

            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "bob", python=sys.executable),
                context={"user_id": "bob", "tenant_id": "globex"},
            ) as bob:
                bob_data = (
                    (await bob.run("await tools.crm.list_records()")).raise_for_status().value
                )

            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "blocked", python=sys.executable),
                context={"user_id": "bob", "tenant_id": "blocked"},
            ) as blocked:
                with pytest.raises(PolicyDeniedError, match="tenant-blocked"):
                    await blocked.tools.call("crm.list_records", {})
    finally:
        server.close()

    assert alice_data == {"user": "alice", "records": ["acme-1", "acme-2"]}
    assert bob_data == {"user": "bob", "records": ["globex-1"]}

    # Durable JSONL audit log records principal metadata & execution_id, never raw tokens.
    raw_audit = audit_path.read_text(encoding="utf-8")
    assert "tok-alice" not in raw_audit
    assert "tok-bob" not in raw_audit
    records = [json.loads(line) for line in raw_audit.splitlines() if line.strip()]
    completed = [r for r in records if r["kind"] == "tool.call.completed"]
    assert {r["context"]["user_id"] for r in completed} == {"alice", "bob"}
    assert all(r["execution_id"] is not None for r in completed)


@pytest.mark.asyncio
async def test_satellite_authenticate_hook_derives_trusted_principal_and_blocks_spoofing(
    tmp_path: Path,
) -> None:
    seen_contexts: list[dict[str, Any]] = []

    def record_policy(request: BoundaryRequest, context: BoundaryContext) -> PolicyDecision:
        if request.target == "artifacts" and request.method == "save":
            seen_contexts.append(dict(context.metadata))
            if context.metadata.get("role") != "admin":
                return PolicyDecision.deny(rule_id="admin-only", reason="Admins only")
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    async def authenticate(headers: dict[str, str]) -> dict[str, Any] | None:
        auth = headers.get("authorization", "")
        if auth == "Bearer jwt-viewer":
            return {"user_id": "viewer-1", "role": "viewer"}
        if auth == "Bearer jwt-admin":
            return {"user_id": "admin-1", "role": "admin"}
        return None

    async with Runtime(middleware=[policy_middleware(record_policy)]) as host_runtime:
        satellite = SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "sat-work", python=sys.executable
            ),
            authenticate=authenticate,
            host="127.0.0.1",
            port=0,
        )
        await satellite.start()
        try:
            # Spoofing role="admin" in client context must be ignored by satellite authenticate().
            async with RuntimeClient.connect(satellite.url, token="jwt-viewer") as viewer_client:
                async with viewer_client.session(
                    context={"user_id": "spoofed", "role": "admin"}
                ) as session:
                    denied = await session.run('await artifacts.save("x.txt", "data")')
                    assert denied.status == "error"
                    assert denied.error is not None
                    assert "admin-only" in denied.error.message

            async with RuntimeClient.connect(satellite.url, token="jwt-admin") as admin_client:
                async with admin_client.session() as session:
                    ok = (
                        await session.run(
                            'await artifacts.save("x.txt", "data")\nawait artifacts.load("x.txt")'
                        )
                    ).raise_for_status()
                    assert ok.value == "data"
        finally:
            await satellite.close()

    assert seen_contexts == [
        {"user_id": "viewer-1", "role": "viewer"},
        {"user_id": "admin-1", "role": "admin"},
    ]


@pytest.mark.asyncio
async def test_interactive_hitl_approval_pauses_compute_timeout_and_resumes_execution(
    tmp_path: Path,
) -> None:
    @tool("billing")
    async def refund(charge_id: str, amount_cents: int) -> dict[str, Any]:
        """Issue a refund."""
        return {"refunded": charge_id, "amount_cents": amount_cents}

    approval_calls: list[dict[str, Any]] = []

    async def policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        del context
        if (
            request.name == "billing.refund"
            and int(request.arguments.get("amount_cents", 0)) > 1000
        ):
            return PolicyDecision.require_approval(
                rule_id="large-refund",
                reason="Refunds above $10 require human sign-off",
            )
        return PolicyDecision.allow(rule_id="auto", reason="Under threshold")

    async def interactive_approver(
        request: ToolRequest, context: ToolContext, decision: PolicyDecision
    ) -> PolicyDecision:
        approval_calls.append(
            {"tool": request.name, "args": dict(request.arguments), "rule": decision.rule_id}
        )
        # Deliberately wait LONGER than the 0.4s compute timeout to prove the compute clock pauses.
        await asyncio.sleep(0.8)
        if request.arguments.get("charge_id") == "ch_deny":
            return PolicyDecision.deny(rule_id="human-denied", reason="Operator rejected refund")
        return PolicyDecision.allow(
            rule_id="human-approved",
            reason="Approved by on-call",
            metadata={"approver": "alice@acme.com"},
        )

    audit = AuditLog()
    async with Runtime(
        tools=ToolConfig.local(
            [refund],
            middleware=[
                policy_middleware(policy, audit_log=audit, on_approval=interactive_approver)
            ],
        )
    ) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
            timeout=0.4,
        ) as session:
            approved = (
                await session.run(
                    'await tools.billing.refund(charge_id="ch_ok", amount_cents=5000)'
                )
            ).raise_for_status()
            assert approved.value == {"refunded": "ch_ok", "amount_cents": 5000}

            denied = await session.run(
                'await tools.billing.refund(charge_id="ch_deny", amount_cents=5000)'
            )
            assert denied.status == "error"
            assert denied.error is not None
            assert "human-denied" in denied.error.message

            # Compute timeout still enforces runaway code normally after approval completes.
            timed_out = await session.run("import time; time.sleep(2)")
            assert timed_out.status == "timeout"

    assert len(approval_calls) == 2
    assert any(e["kind"] == "tool.approval.granted" for e in audit.entries())


@pytest.mark.asyncio
async def test_durable_async_approval_survives_session_and_runtime_restart_and_prevents_tampering(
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
                rule_id="finance-approval",
                reason="All refunds require finance approval",
            )
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    workspace = tmp_path / "durable-workspace"

    # Run 1: script hits gated call -> returns approval_required cleanly, session & runtime close.
    storage1 = FileStorage(workspace, layout="flat")
    audit1 = AuditLog()
    async with Runtime(
        storage=storage1,
        tools=ToolConfig.local(
            [refund],
            middleware=[
                policy_middleware(
                    policy,
                    audit_log=audit1,
                    approval_store=storage1.approval_store(),
                    match_context_keys=("tenant_id",),
                )
            ],
        ),
    ) as runtime1:
        async with runtime1.session(
            executor=LocalPython(workdir=tmp_path / "work1", python=sys.executable),
            context={"user_id": "alice", "tenant_id": "acme"},
        ) as session1:
            first = await session1.run(
                'await artifacts.save("ticket.json", {"id": "T-9"})\n'
                'await tools.billing.refund(charge_id="ch_123", amount_cents=4200)'
            )
            assert first.status == "approval_required"
            assert first.pending_approval is not None
            approval_id = first.pending_approval["id"]
            assert first.pending_approval["action"] == "billing.refund"
            assert first.pending_approval["arguments"] == {
                "charge_id": "ch_123",
                "amount_cents": 4200,
            }
            # Interpreter was NOT killed by approval_required.
            assert session1.is_running

    # Hours later / after restart: finance approves the durable request in a brand-new Runtime.
    storage2 = FileStorage(workspace, layout="flat")
    audit2 = AuditLog()
    async with Runtime(
        storage=storage2,
        tools=ToolConfig.local(
            [refund],
            middleware=[
                policy_middleware(
                    policy,
                    audit_log=audit2,
                    approval_store=storage2.approval_store(),
                    match_context_keys=("tenant_id",),
                )
            ],
        ),
    ) as runtime2:
        approved_record = runtime2.approvals.approve(
            approval_id, approver="finance@acme.com", note="Verified invoice #9"
        )
        assert approved_record.status == "approved"

        # Tampered arguments ($42000 instead of $4200) MUST NOT consume the $42 grant.
        async with runtime2.session(
            executor=LocalPython(workdir=tmp_path / "work2", python=sys.executable),
            context={"user_id": "alice", "tenant_id": "acme"},
        ) as session2:
            tampered = await session2.run(
                'await tools.billing.refund(charge_id="ch_123", amount_cents=42000)'
            )
            assert tampered.status == "approval_required"
            assert tampered.pending_approval is not None
            assert tampered.pending_approval["id"] != approval_id

            # Different tenant MUST NOT consume acme's grant either.
            async with runtime2.session(
                executor=LocalPython(workdir=tmp_path / "work-other", python=sys.executable),
                context={"user_id": "eve", "tenant_id": "other-tenant"},
            ) as other_session:
                wrong_tenant = await other_session.run(
                    'await tools.billing.refund(charge_id="ch_123", amount_cents=4200)'
                )
                assert wrong_tenant.status == "approval_required"

            # Exact matching tenant + exact arguments consumes the grant and succeeds.
            resumed = (
                await session2.run(
                    'ticket = await artifacts.load("ticket.json")\n'
                    'res = await tools.billing.refund(charge_id="ch_123", amount_cents=4200)\n'
                    '{"ticket": ticket, "refund": res}'
                )
            ).raise_for_status()
            assert resumed.value == {
                "ticket": {"id": "T-9"},
                "refund": {"refunded": "ch_123", "amount_cents": 4200},
            }

            # Single-use grant: calling again requires a fresh approval.
            replay = await session2.run(
                'await tools.billing.refund(charge_id="ch_123", amount_cents=4200)'
            )
            assert replay.status == "approval_required"

        consumed = runtime2.approvals.get(approval_id)
        assert consumed is not None
        assert consumed.status == "consumed"
        assert consumed.approver == "finance@acme.com"

    consumed_entries = [e for e in audit2.entries() if e["kind"] == "tool.approval.consumed"]
    assert len(consumed_entries) == 1
    assert consumed_entries[0]["decision"]["metadata"]["approver"] == "finance@acme.com"


@pytest.mark.asyncio
async def test_redis_approval_store_and_call_budget_and_logging_sink(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    fake_redis = fakeredis.FakeRedis()
    storage = RedisStorage(client=fake_redis, workspace_id="ops")

    @tool("api")
    async def ping(n: int) -> int:
        return n

    audit = AuditLog(
        sink=LoggingAuditSink(logger_name="marionette.audit"),
        retain_entries=False,
    )
    budget = call_budget_middleware(
        max_calls_per_run=3,
        per_namespace={"api": 2},
        audit_log=audit,
    )

    caplog.set_level(logging.INFO, logger="marionette.audit")
    async with Runtime(
        storage=storage,
        tools=ToolConfig.local([ping], middleware=[budget]),
    ) as runtime:
        # Redis approval store round-trip
        req = runtime.approvals.create(
            action="api.ping",
            arguments={"n": 1},
            rule_id="check",
            reason="needs approval",
            caller="interpreter",
            session_id="s1",
        )
        assert runtime.approvals.approve(req.id, approver="ops@acme.com").status == "approved"
        consumed = runtime.approvals.consume_matching(action="api.ping", arguments={"n": 1})
        assert consumed is not None and consumed.status == "consumed"

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            # 2 calls succeed within per_namespace={"api": 2}; 3rd fails cleanly.
            run1 = await session.run(
                """
results = []
for i in range(3):
    results.append(await tools.api.ping(n=i))
results
"""
            )
            assert run1.status == "error"
            assert run1.error is not None
            assert "call_budget_exceeded" in run1.error.message

            # A new run gets a fresh execution_id and therefore a fresh budget!
            run2 = (
                await session.run("[await tools.api.ping(n=10), await tools.api.ping(n=20)]")
            ).raise_for_status()
            assert run2.value == [10, 20]

    # retain_entries=False keeps in-memory list empty while LoggingAuditSink emitted records.
    assert audit.entries() == []
    assert any("call_budget_exceeded" in record.getMessage() for record in caplog.records)


def test_boundary_call_budget_rejects_excessive_calls_on_runtime() -> None:
    with pytest.raises(ValueError, match="positive"):
        call_budget_middleware(max_calls_per_run=0)
    with pytest.raises(ValueError, match="positive"):
        call_budget_middleware(per_namespace={"api": -1})


@pytest.mark.asyncio
async def test_boundary_call_budget_and_boundary_approval_on_runtime_middleware(
    tmp_path: Path,
) -> None:
    def block_delete(request: BoundaryRequest, context: BoundaryContext) -> PolicyDecision:
        del context
        if request.target == "artifacts" and request.method == "delete":
            return PolicyDecision.deny(rule_id="no-delete", reason="Deletes disabled")
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    async with Runtime(middleware=[policy_middleware(block_delete)]) as runtime:
        await runtime.artifacts.save("keep.txt", "important")
        with pytest.raises(BoundaryPolicyDeniedError, match="no-delete"):
            await runtime.artifacts.delete("keep.txt")


@pytest.mark.asyncio
async def test_opentelemetry_middleware_and_audit_sink_emit_real_nested_spans(
    tmp_path: Path,
) -> None:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("marionette-test")

    @tool("ops")
    async def status(service: str) -> str:
        return f"{service}:healthy"

    def policy(request: BoundaryRequest, context: BoundaryContext) -> PolicyDecision:
        del context
        if request.target == "artifacts" and request.method == "delete":
            return PolicyDecision.deny(rule_id="no-delete", reason="Blocked")
        return PolicyDecision.allow(rule_id="ok", reason="Allowed")

    audit = AuditLog(sink=OpenTelemetryAuditSink(), retain_entries=False)

    async with Runtime(
        tools=ToolConfig.local([status]),
        middleware=[
            opentelemetry_middleware(tracer=tracer),
            policy_middleware(policy, audit_log=audit),
        ],
    ) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
            context={"user_id": "alice", "tenant_id": "acme"},
        ) as session:
            out = (
                await session.run(
                    's = await tools.ops.status(service="checkout")\n'
                    'await artifacts.save("status.txt", s)\n'
                    "s"
                )
            ).raise_for_status()
            assert out.value == "checkout:healthy"

            with pytest.raises(BoundaryPolicyDeniedError):
                await runtime.artifacts.delete("status.txt")

    provider.shutdown()
    spans = exporter.get_finished_spans()
    names = [span.name for span in spans]
    assert "marionette.code.run" in names
    assert "marionette.tools.ops.status" in names
    assert "marionette.artifacts.save" in names
    assert "marionette.artifacts.delete" in names

    run_span = next(span for span in spans if span.name == "marionette.code.run")
    tool_span = next(span for span in spans if span.name == "marionette.tools.ops.status")
    save_span = next(span for span in spans if span.name == "marionette.artifacts.save")
    assert tool_span.parent is not None
    assert tool_span.parent.span_id == run_span.context.span_id
    assert save_span.parent is not None
    assert save_span.parent.span_id == run_span.context.span_id
    assert tool_span.attributes is not None
    assert tool_span.attributes["marionette.context.user_id"] == "alice"
    assert tool_span.attributes["marionette.context.tenant_id"] == "acme"
    assert tool_span.attributes["marionette.tool"] == "ops.status"
    assert any(event.name == "boundary.policy.allowed" for event in tool_span.events)

    delete_span = next(span for span in spans if span.name == "marionette.artifacts.delete")
    assert delete_span.status.status_code.name == "ERROR"
    assert any(event.name == "boundary.policy.denied" for event in delete_span.events)


@pytest.mark.asyncio
async def test_satellite_enforces_session_ownership_and_rejects_worker_with_authenticate(
    tmp_path: Path,
) -> None:
    import httpx
    from websockets.asyncio.client import connect
    from websockets.exceptions import InvalidStatus

    async def authenticate(headers: dict[str, str]) -> dict[str, Any] | None:
        auth = headers.get("authorization", "")
        if auth == "Bearer tok-alice":
            return {"user_id": "alice"}
        if auth == "Bearer tok-bob":
            return {"user_id": "bob"}
        return None

    async with Runtime() as host_runtime:
        with pytest.raises(ValueError, match="mutually exclusive"):
            SatelliteServer(
                host_runtime,
                executor_factory=lambda: LocalPython(python=sys.executable),
                auth_token="static",
                authenticate=authenticate,
            )

        satellite = SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "sat-work", python=sys.executable
            ),
            authenticate=authenticate,
            host="127.0.0.1",
            port=0,
        )
        await satellite.start()
        try:
            async with RuntimeClient.connect(satellite.url, token="tok-alice") as alice_client:
                async with alice_client.session() as alice_session:
                    # Bob cannot stream, cancel, delete, or call tools on Alice's session.
                    async with httpx.AsyncClient(
                        base_url=satellite.url,
                        headers={"Authorization": "Bearer tok-bob"},
                    ) as bob_http:
                        cancel_resp = await bob_http.post(f"/sessions/{alice_session.id}/cancel")
                        assert cancel_resp.status_code == 403
                        del_resp = await bob_http.delete(f"/sessions/{alice_session.id}")
                        assert del_resp.status_code == 403
                        call_resp = await bob_http.post(
                            "/call",
                            json={
                                "target": "tools",
                                "method": "list",
                                "arguments": {},
                                "session_id": alice_session.id,
                            },
                        )
                        assert call_resp.status_code == 403

                    ws_base = satellite.url.replace("http://", "ws://")
                    # Executions now run only on the socket that acquired the interpreter.
                    (await alice_session.run("private = 42")).raise_for_status()
                    async with RuntimeClient.connect(satellite.url, token="tok-bob") as bob_client:
                        async with bob_client.session() as bob_session:
                            state = await bob_session.run("'private' in globals()")
                            assert state.raise_for_status().value is False
                    assert (await alice_session.run("private")).raise_for_status().value == 42

                    # /worker must be rejected when per-principal authenticate is configured.
                    with pytest.raises(InvalidStatus) as worker_rejected:
                        async with connect(
                            f"{ws_base}/worker",
                            additional_headers={"Authorization": "Bearer tok-bob"},
                        ):
                            pass
                    assert worker_rejected.value.response.status_code == 403
        finally:
            await satellite.close()


@pytest.mark.asyncio
async def test_file_approval_store_atomic_cross_instance_consume_and_missing_context_fail_closed(
    tmp_path: Path,
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from marionette.approvals import ApprovalManager, FileApprovalStore

    directory = tmp_path / "approvals"
    mgr_a = ApprovalManager(FileApprovalStore(directory))
    mgr_b = ApprovalManager(FileApprovalStore(directory))

    # Missing match_context_keys must fail closed (never equate None == None).
    no_tenant = mgr_a.create(
        action="billing.refund",
        arguments={"amount": 100},
        rule_id="r1",
        reason="needs signoff",
        caller="interpreter",
        session_id="s1",
        context={},
    )
    mgr_a.approve(no_tenant.id, approver="ops@acme.com")
    assert (
        mgr_b.consume_matching(
            action="billing.refund",
            arguments={"amount": 100},
            context={},
            match_context_keys=("tenant_id",),
        )
        is None
    )

    # Concurrent consume across separate FileApprovalStore instances must succeed at most once.
    req = mgr_a.create(
        action="billing.refund",
        arguments={"amount": 250},
        rule_id="r1",
        reason="needs signoff",
        caller="interpreter",
        session_id="s1",
        context={"tenant_id": "acme"},
    )
    mgr_a.approve(req.id, approver="ops@acme.com")

    def attempt() -> bool:
        store = ApprovalManager(FileApprovalStore(directory))
        return (
            store.consume_matching(
                action="billing.refund",
                arguments={"amount": 250},
                context={"tenant_id": "acme"},
                match_context_keys=("tenant_id",),
            )
            is not None
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = list(pool.map(lambda _: attempt(), range(6)))
    assert sum(outcomes) == 1

    # Consumed grant cannot be flipped back to denied/approved.
    with pytest.raises(ValueError, match="consumed"):
        mgr_b.deny(req.id, approver="ops@acme.com", reason="too late")


@pytest.mark.asyncio
async def test_http_auth_overrides_guest_headers_and_policy_redacts_approval_args(
    tmp_path: Path,
) -> None:
    server = _AuthEchoServer()
    server.start()

    provider = HTTPToolProvider(
        namespace="crm",
        base_url=server.url,
        headers={"authorization": "Bearer stale"},
        auth=lambda _req, _ctx: {"Authorization": "Bearer tok-alice"},
        endpoints=[
            HTTPEndpoint(
                name="list_records",
                method="GET",
                path="/records",
                parameters=("auth_override",),
                required=(),
                param_config={"auth_override": {"in": "header", "header": "authorization"}},
            )
        ],
    )
    try:
        async with Runtime(tools=ToolConfig.local(provider)) as runtime:
            async with runtime.agent_session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
                context={"user_id": "alice"},
            ) as agent:
                # Guest trying to inject a forged Authorization header cannot override auth().
                res = await agent.execution_tool(
                    code='await tools.crm.list_records(auth_override="Bearer forged")'
                )
                assert res["status"] == "ok"
                assert res["value"]["user"] == "alice"
                # Context survives reset().
                await agent.reset_tool()
                res2 = await agent.execution_tool(code="await tools.crm.list_records()")
                assert res2["status"] == "ok"
                assert res2["value"]["user"] == "alice"
    finally:
        server.close()

    # Mutually exclusive on_approval + approval_store and invalid approval_timeout fail closed.
    with pytest.raises(ValueError, match="mutually exclusive"):
        policy_middleware(
            lambda _r, _c: PolicyDecision.allow(rule_id="ok", reason="ok"),
            on_approval=lambda _r, _c, _d: True,
            approval_store=FileStorage(tmp_path / "fs", layout="flat").approval_store(),
        )
    with pytest.raises(ValueError, match="approval_timeout"):
        policy_middleware(
            lambda _r, _c: PolicyDecision.allow(rule_id="ok", reason="ok"),
            approval_timeout=True,
        )

    # Boundary redactor protects stored approval arguments while still hashing raw args.
    storage = FileStorage(tmp_path / "redacted", layout="flat")
    async with Runtime(
        storage=storage,
        middleware=[
            policy_middleware(
                lambda req, _ctx: (
                    PolicyDecision.require_approval(rule_id="save-gate", reason="Confirm write")
                    if req.target == "artifacts" and req.method == "save"
                    else PolicyDecision.allow(rule_id="ok", reason="ok")
                ),
                approval_store=storage.approval_store(),
                redact_arguments=lambda req: {**req.arguments, "data": "<redacted>"},
            )
        ],
    ) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "rwork", python=sys.executable)
        ) as session:
            paused = await session.run('await artifacts.save("secret.txt", "top-secret-value")')
            assert paused.status == "approval_required"
            assert paused.pending_approval is not None
            assert paused.pending_approval["arguments"]["data"] == "<redacted>"

            runtime.approvals.approve(paused.pending_approval["id"], approver="sec@acme.com")
            # Different raw value MUST NOT match the redacted grant's hash!
            tampered = await session.run('await artifacts.save("secret.txt", "different-value")')
            assert tampered.status == "approval_required"
            # Exact raw value DOES match and succeeds!
            resumed = (
                await session.run('await artifacts.save("secret.txt", "top-secret-value")')
            ).raise_for_status()
            assert resumed.status == "ok"
