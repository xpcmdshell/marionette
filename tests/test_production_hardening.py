from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import (
    AuditLog,
    CodeRuntime,
    FileStorage,
    LocalSubprocessExecutor,
    PolicyDecision,
    PolicyDeniedError,
    PythonToolProvider,
    RemoteSatelliteExecutor,
    Sandbox,
    SatelliteServer,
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
