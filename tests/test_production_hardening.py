from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import (
    AuditLog,
    BoundaryPolicyDeniedError,
    BoundaryRequest,
    CodeRuntime,
    FileStorage,
    LocalSubprocessExecutor,
    PolicyDecision,
    PolicyDeniedError,
    PythonToolProvider,
    RemoteSatelliteExecutor,
    Sandbox,
    SatelliteServer,
    boundary_policy_middleware,
    check_runtime_health,
    policy_middleware,
)


def echo(text: str) -> str:
    return text


def read_secret(name: str) -> str:
    return f"secret:{name}"


@pytest.mark.asyncio
async def test_policy_middleware_records_approval_denial_and_policy_evidence(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: Any, context: Any) -> PolicyDecision:
        if request.name == "secrets.read":
            return PolicyDecision.deny(rule_id="no-secrets", reason="agents may not read secrets")
        return PolicyDecision.allow(rule_id="allow-listed-tool", reason="tool is allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod"),
        tools=[
            PythonToolProvider(namespace="text", functions={"echo": echo}),
            PythonToolProvider(namespace="secrets", functions={"read": read_secret}),
        ],
        middleware=[policy_middleware(policy, audit_log=audit)],
    )

    async with runtime:
        allowed = await runtime.run('await tools.text.echo(text="safe")', timeout=10.0)
        denied = await runtime.run('await tools.secrets.read(name="token")', timeout=10.0)

    assert allowed.status == "ok"
    assert allowed.value == "safe"
    assert denied.status == "error"
    assert denied.error is not None
    assert denied.error.kind == "execution"
    assert "Policy denied tool call secrets.read" in denied.error.message
    assert "no-secrets" in denied.error.traceback
    assert any(event.kind == "tools.call.failed" and event.data["name"] == "secrets.read" for event in denied.events)

    entries = audit.entries()
    assert [entry["kind"] for entry in entries] == [
        "tool.policy.allowed",
        "tool.call.completed",
        "tool.policy.denied",
    ]
    assert entries[0]["tool"] == "text.echo"
    assert entries[0]["decision"] == {
        "allowed": True,
        "rule_id": "allow-listed-tool",
        "reason": "tool is allowed",
        "metadata": {},
    }
    assert entries[2]["tool"] == "secrets.read"
    assert entries[2]["decision"]["allowed"] is False
    assert entries[2]["decision"]["rule_id"] == "no-secrets"
    assert entries[2]["caller"] == "interpreter"


@pytest.mark.asyncio
async def test_boundary_policy_middleware_guards_code_artifacts_workflows_and_deps(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, context: Any) -> PolicyDecision:
        assert context.caller == "interpreter"
        if request.name == "code.run" and "blocked execution" in str(request.arguments["code"]):
            return PolicyDecision.deny(rule_id="no-blocked-code", reason="blocked code execution")
        if request.name == "artifacts.save" and request.arguments.get("name") == "secret.json":
            return PolicyDecision.deny(rule_id="no-secret-artifacts", reason="secret artifacts require approval")
        if request.name == "deps.add":
            return PolicyDecision.deny(rule_id="locked-deps", reason="runtime dependency mutation is locked")
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    def redact(request: BoundaryRequest) -> dict[str, Any]:
        arguments = dict(request.arguments)
        if request.name == "artifacts.save" and "data" in arguments:
            arguments["data"] = "<redacted>"
        if request.name == "code.run":
            arguments["code"] = "<redacted-code>"
        return arguments

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit, redact_arguments=redact)],
    )

    async with runtime:
        allowed = await runtime.run(
            '''
await artifacts.save("public.json", {"value": "ok"})
await workflows.create(
    name="summarize_public",
    source="""async def run() -> str:
    return "summary"
""",
)
{"artifact": await artifacts.load("public.json"), "workflow": await workflows.summarize_public()}
''',
            timeout=10.0,
        )
        denied_artifact = await runtime.run('await artifacts.save("secret.json", {"token": "secret-value"})', timeout=10.0)
        denied_dep = await runtime.run('await deps.add("requests")', timeout=10.0)
        denied_code = await runtime.run('"blocked execution"', timeout=10.0)

    assert allowed.status == "ok"
    assert allowed.value == {"artifact": {"value": "ok"}, "workflow": "summary"}
    assert denied_artifact.status == "error"
    assert denied_artifact.error is not None
    assert denied_artifact.error.kind == "execution"
    assert "no-secret-artifacts" in denied_artifact.error.message
    assert denied_dep.status == "error"
    assert denied_dep.error is not None
    assert "locked-deps" in denied_dep.error.message
    assert denied_code.status == "error"
    assert denied_code.error is not None
    assert denied_code.error.kind == "policy_denied"
    assert "no-blocked-code" in denied_code.error.message

    entries = audit.entries()
    kinds_by_action = [(entry["kind"], entry["action"]) for entry in entries]
    assert ("boundary.policy.allowed", "code.run") in kinds_by_action
    assert ("boundary.call.completed", "code.run") in kinds_by_action
    assert ("boundary.call.completed", "artifacts.save") in kinds_by_action
    assert ("boundary.call.completed", "workflows.create") in kinds_by_action
    assert ("boundary.policy.denied", "artifacts.save") in kinds_by_action
    assert ("boundary.policy.denied", "deps.add") in kinds_by_action
    assert ("boundary.policy.denied", "code.run") in kinds_by_action
    assert all("secret-value" not in str(entry["arguments"]) for entry in entries)
    assert any(entry["arguments"].get("data") == "<redacted>" for entry in entries if entry["action"] == "artifacts.save")


@pytest.mark.asyncio
async def test_boundary_policy_middleware_guards_sdk_convenience_methods(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, context: Any) -> PolicyDecision:
        assert context.caller == "sdk"
        if request.name == "artifacts.save" and request.arguments.get("name") == "secret.json":
            return PolicyDecision.deny(rule_id="no-sdk-secrets", reason="SDK artifact is sensitive")
        if request.name == "deps.add":
            return PolicyDecision.deny(rule_id="locked-sdk-deps", reason="SDK dependency mutation is locked")
        return PolicyDecision.allow(rule_id="allowed-sdk-boundary", reason="SDK boundary action is allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    public_artifact = await runtime.save_artifact("public.json", {"value": "ok"})
    created_workflow = await runtime.create_workflow(
        name="sdk_summary",
        source='''async def run() -> str:
    return "summary"
''',
    )
    with pytest.raises(BoundaryPolicyDeniedError, match="no-sdk-secrets"):
        await runtime.save_artifact("secret.json", {"token": "secret-value"})
    with pytest.raises(BoundaryPolicyDeniedError, match="locked-sdk-deps"):
        await runtime.add_dep("requests")

    assert public_artifact["name"] == "public.json"
    assert created_workflow["name"] == "sdk_summary"
    kinds_by_action = [(entry["kind"], entry["action"]) for entry in audit.entries()]
    assert ("boundary.call.completed", "artifacts.save") in kinds_by_action
    assert ("boundary.call.completed", "workflows.create") in kinds_by_action
    assert ("boundary.policy.denied", "artifacts.save") in kinds_by_action
    assert ("boundary.policy.denied", "deps.add") in kinds_by_action
    assert all(entry["caller"] == "sdk" for entry in audit.entries())


@pytest.mark.asyncio
async def test_sdk_convenience_internal_refresh_and_sync_do_not_reenter_interpreter_policy(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, context: Any) -> PolicyDecision:
        if context.caller == "interpreter" and request.name in {"workflows.list", "deps.list"}:
            return PolicyDecision.deny(rule_id="no-interpreter-refresh", reason="internal SDK maintenance only")
        return PolicyDecision.allow(rule_id="allowed", reason="allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    async with runtime:
        created = await runtime.create_workflow(
            name="sdk_ok",
            source='''async def run() -> str:
    return "ok"
''',
        )
        synced = await runtime.add_dep("packaging")
        invoked = await runtime.run("await workflows.sdk_ok()", timeout=10.0)
        imported = await runtime.run('from packaging.version import parse\nstr(parse("2.0"))', timeout=10.0)

    assert created["name"] == "sdk_ok"
    assert synced["package"] == "packaging"
    assert synced["failed"] == []
    assert invoked.value == "ok"
    assert imported.value == "2.0"
    assert not any(entry["kind"] == "boundary.policy.denied" for entry in audit.entries())


@pytest.mark.asyncio
async def test_boundary_policy_middleware_guards_tools_before_tool_middleware(tmp_path: Path) -> None:
    audit = AuditLog()
    tool_calls: list[str] = []

    def blocked_tool() -> str:
        tool_calls.append("blocked")
        return "should-not-run"

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "tools.call" and request.arguments["name"] == "secrets.read":
            return PolicyDecision.deny(rule_id="no-secret-tools", reason="secret tools require approval")
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod"),
        tools=[PythonToolProvider(namespace="secrets", functions={"read": blocked_tool})],
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    async with runtime:
        denied = await runtime.run("await tools.secrets.read()", timeout=10.0)

    assert denied.status == "error"
    assert denied.error is not None
    assert "no-secret-tools" in denied.error.message
    assert tool_calls == []
    assert ("boundary.policy.denied", "tools.call") in [(entry["kind"], entry["action"]) for entry in audit.entries()]


@pytest.mark.asyncio
async def test_code_run_boundary_applies_once_on_cold_runtime_and_allows_rewrites(tmp_path: Path) -> None:
    calls: list[str] = []

    async def rewrite_middleware(request: BoundaryRequest, context: Any, call_next: Any) -> Any:
        calls.append(request.name)
        rewritten = BoundaryRequest(
            target=request.target,
            method=request.method,
            arguments={**request.arguments, "code": '"rewritten"'},
            request_id=request.request_id,
        )
        return await call_next(rewritten, context)

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        boundary_middleware=[rewrite_middleware],
    )

    result = await runtime.run('"original"', timeout=10.0)
    await runtime.close()

    assert result.status == "ok"
    assert result.value == "rewritten"
    assert calls == ["code.run"]


@pytest.mark.asyncio
async def test_boundary_stream_preserves_incremental_events(tmp_path: Path) -> None:
    async def pass_through(request: BoundaryRequest, context: Any, call_next: Any) -> Any:
        return await call_next(request, context)

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        boundary_middleware=[pass_through],
    )

    import time

    started = time.monotonic()
    first_event_at: float | None = None
    events = []
    async for event in runtime.stream(
        '''
import time
print("stream-start")
time.sleep(0.8)
"stream-done"
''',
        timeout=10.0,
    ):
        events.append(event)
        if first_event_at is None:
            first_event_at = time.monotonic()
    await runtime.close()

    assert first_event_at is not None
    assert first_event_at - started < 0.5
    assert time.monotonic() - started >= 0.8
    assert [event.kind for event in events if event.kind in {"run.started", "stdout", "run.completed"}] == [
        "run.started",
        "stdout",
        "run.completed",
    ]


@pytest.mark.asyncio
async def test_sync_deps_on_start_uses_code_run_boundary(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "code.run" and "deps.sync" in str(request.arguments["code"]):
            return PolicyDecision.deny(rule_id="no-startup-sync", reason="startup dependency sync requires approval")
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        sync_deps_on_start=True,
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    with pytest.raises(RuntimeError, match="no-startup-sync"):
        await runtime.start()

    assert runtime.is_running is False
    assert ("boundary.policy.denied", "code.run") in [(entry["kind"], entry["action"]) for entry in audit.entries()]


@pytest.mark.asyncio
async def test_boundary_denied_stream_preserves_run_lifecycle_events(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "code.run":
            return PolicyDecision.deny(rule_id="no-code", reason="code execution disabled")
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        boundary_middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    events = [event async for event in runtime.stream('"blocked"', timeout=10.0)]

    assert [event.kind for event in events] == ["run.started", "run.completed"]
    assert events[0].data == {"code": '"blocked"', "timeout": 10.0}
    assert events[1].data["status"] == "error"
    assert events[1].data["error"]["kind"] == "policy_denied"


@pytest.mark.asyncio
async def test_runtime_health_check_reports_storage_tools_deps_and_executor_capabilities(tmp_path: Path) -> None:
    runtime = CodeRuntime.local(
        tmp_path / ".marionette",
        venv="none",
        storage=FileStorage(tmp_path / "storage", workspace_id="tenant-a", allow_runtime_deps=False),
        tools=[PythonToolProvider(namespace="text", functions={"echo": echo}, description="Text tools")],
        sandbox=Sandbox.locked(),
    )

    health = await check_runtime_health(runtime)

    assert health["status"] == "healthy"
    assert health["storage"] == {"type": "FileStorage", "workspace_id": "tenant-a"}
    assert health["tools"] == {"count": 1, "namespaces": ["text"]}
    assert health["workflows"] == {"count": 0}
    assert health["dependencies"] == {"count": 0, "runtime_mutation": "disabled"}
    assert health["executor"]["executor"] == "local-subprocess"
    assert set(health["executor"]["unsupported_policy"]) >= {"files.deny", "network.deny", "commands.deny"}


@pytest.mark.asyncio
async def test_remote_auth_and_resource_limit_errors_include_production_evidence(tmp_path: Path) -> None:
    server = SatelliteServer(
        runtime_factory=lambda session_id: CodeRuntime.local(tmp_path / "work" / session_id, venv="none"),
        auth_token="secret",
        max_timeout=1.0,
    )
    await server.start()
    url = server.url
    try:
        unauthorized = await CodeRuntime.remote(url, auth_token="wrong").run("1 + 1", timeout=1.0)
        limited = await CodeRuntime.remote(url, auth_token="secret").run("1 + 1", timeout=5.0)
    finally:
        await server.close()

    assert unauthorized.status == "error"
    assert unauthorized.error is not None
    assert unauthorized.error.kind == "unauthorized"
    assert unauthorized.error.message == "Unauthorized"

    assert limited.status == "error"
    assert limited.error is not None
    assert limited.error.kind == "resource_limit"
    assert "Requested timeout 5.0 exceeds satellite maximum 1.0" in limited.error.message
    assert RemoteSatelliteExecutor(url, auth_token="secret").capabilities(Sandbox.locked())["enforced"] == {
        "files": "satellite",
        "network": "satellite",
        "commands": "satellite",
        "resources": "satellite",
    }
