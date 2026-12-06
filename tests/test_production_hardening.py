from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    AuditLog,
    BoundaryPolicyDeniedError,
    BoundaryRequest,
    FileStorage,
    LocalPython,
    PolicyDecision,
    PythonToolProvider,
    Runtime,
    ToolConfig,
    boundary_policy_middleware,
    check_runtime_health,
    policy_middleware,
)


def echo(text: str) -> str:
    return text


def read_secret(name: str) -> str:
    return f"secret:{name}"


@pytest.mark.asyncio
async def test_policy_middleware_records_approval_denial_and_policy_evidence(
    tmp_path: Path,
) -> None:
    audit = AuditLog()

    def policy(request: Any, context: Any) -> PolicyDecision:
        if request.name == "secrets.read":
            return PolicyDecision.deny(rule_id="no-secrets", reason="agents may not read secrets")
        return PolicyDecision.allow(rule_id="allow-listed-tool", reason="tool is allowed")

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="prod"),
        tools=ToolConfig.local(
            [
                PythonToolProvider(namespace="text", functions={"echo": echo}),
                PythonToolProvider(namespace="secrets", functions={"read": read_secret}),
            ],
            middleware=[policy_middleware(policy, audit_log=audit)],
        ),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            allowed = await session.run('await tools.text.echo(text="safe")', timeout=10.0)
            denied = await session.run('await tools.secrets.read(name="token")', timeout=10.0)

    assert allowed.status == "ok"
    assert allowed.value == "safe"
    assert denied.status == "error"
    assert denied.error is not None
    assert denied.error.kind == "policy_denied"
    assert "Policy denied tool call secrets.read" in denied.error.message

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
async def test_boundary_policy_middleware_guards_code_artifacts_workflows_and_deps(
    tmp_path: Path,
) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, context: Any) -> PolicyDecision:
        assert context.caller == "interpreter"
        if request.name == "code.run" and "blocked execution" in str(request.arguments["code"]):
            return PolicyDecision.deny(rule_id="no-blocked-code", reason="blocked code execution")
        if request.name == "artifacts.save" and request.arguments.get("name") == "secret.json":
            return PolicyDecision.deny(
                rule_id="no-secret-artifacts", reason="secret artifacts require approval"
            )
        if request.name == "deps.add":
            return PolicyDecision.deny(
                rule_id="locked-deps", reason="runtime dependency mutation is locked"
            )
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    def redact(request: BoundaryRequest) -> dict[str, Any]:
        arguments = dict(request.arguments)
        if request.name == "artifacts.save" and "data" in arguments:
            arguments["data"] = "<redacted>"
        if request.name == "code.run":
            arguments["code"] = "<redacted-code>"
        return arguments

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        middleware=[boundary_policy_middleware(policy, audit_log=audit, redact_arguments=redact)],
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            allowed = await session.run(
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
            denied_artifact = await session.run(
                'await artifacts.save("secret.json", {"token": "secret-value"})', timeout=10.0
            )
            denied_dep = await session.run('await deps.add("requests")', timeout=10.0)
            denied_code = await session.run('"blocked execution"', timeout=10.0)

    assert allowed.status == "ok"
    assert allowed.value == {"artifact": {"value": "ok"}, "workflow": "summary"}
    assert denied_artifact.status == "error"
    assert denied_artifact.error is not None
    assert denied_artifact.error.kind == "policy_denied"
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
    assert any(
        entry["arguments"].get("data") == "<redacted>"
        for entry in entries
        if entry["action"] == "artifacts.save"
    )


@pytest.mark.asyncio
async def test_boundary_policy_middleware_guards_sdk_convenience_methods(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, context: Any) -> PolicyDecision:
        assert context.caller == "sdk"
        if request.name == "artifacts.save" and request.arguments.get("name") == "secret.json":
            return PolicyDecision.deny(rule_id="no-sdk-secrets", reason="SDK artifact is sensitive")
        if request.name == "deps.add":
            return PolicyDecision.deny(
                rule_id="locked-sdk-deps", reason="SDK dependency mutation is locked"
            )
        return PolicyDecision.allow(
            rule_id="allowed-sdk-boundary", reason="SDK boundary action is allowed"
        )

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    async with runtime:
        public_artifact = await runtime.artifacts.save("public.json", {"value": "ok"})
        created_workflow = await runtime.workflows.create(
            name="sdk_summary",
            source="""async def run() -> str:
    return "summary"
""",
        )
        with pytest.raises(BoundaryPolicyDeniedError, match="no-sdk-secrets"):
            await runtime.artifacts.save("secret.json", {"token": "secret-value"})
        with pytest.raises(BoundaryPolicyDeniedError, match="locked-sdk-deps"):
            await runtime.deps.add("requests")

    assert public_artifact["name"] == "public.json"
    assert created_workflow["name"] == "sdk_summary"
    assert ("boundary.call.completed", "artifacts.save") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]
    assert ("boundary.call.completed", "workflows.create") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]
    assert ("boundary.policy.denied", "artifacts.save") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]
    assert ("boundary.policy.denied", "deps.add") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]
    assert all(entry["caller"] == "sdk" for entry in audit.entries())


@pytest.mark.asyncio
async def test_boundary_policy_middleware_guards_tools_before_tool_middleware(
    tmp_path: Path,
) -> None:
    audit = AuditLog()
    tool_calls: list[str] = []

    def blocked_tool() -> str:
        tool_calls.append("blocked")
        return "should-not-run"

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "tools.call" and request.arguments["name"] == "secrets.read":
            return PolicyDecision.deny(
                rule_id="no-secret-tools", reason="secret tools require approval"
            )
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="prod"),
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="secrets", functions={"read": blocked_tool})]
        ),
        middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            denied = await session.run("await tools.secrets.read()", timeout=10.0)
    assert denied.status == "error"
    assert denied.error is not None
    assert "no-secret-tools" in denied.error.message
    assert tool_calls == []
    assert ("boundary.policy.denied", "tools.call") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]


@pytest.mark.asyncio
async def test_code_run_boundary_applies_once_on_cold_runtime_and_allows_rewrites(
    tmp_path: Path,
) -> None:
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

    runtime = Runtime(middleware=[rewrite_middleware])
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run('"original"', timeout=10.0)

    assert result.status == "ok"
    assert result.value == "rewritten"
    assert calls == ["code.run"]


@pytest.mark.asyncio
async def test_boundary_middleware_preserves_incremental_output() -> None:
    released = asyncio.Event()

    async def wait_for_release() -> None:
        await released.wait()

    async def pass_through(request: BoundaryRequest, context: Any, call_next: Any) -> Any:
        return await call_next(request, context)

    async with Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="control", functions={"wait": wait_for_release})]
        ),
        middleware=[pass_through],
    ) as runtime:
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            async with session.stream(
                "print('ready'); await tools.control.wait(); 42", timeout=5
            ) as events:
                observed_output = False
                async for event in events:
                    if event.kind == "stdout" and "ready" in event.data["text"]:
                        observed_output = True
                        released.set()
                    if event.kind == "run.completed":
                        assert observed_output
                        assert event.data["status"] == "ok"
                        assert event.data["value"] == 42


@pytest.mark.asyncio
async def test_session_sync_deps_uses_boundary_policy(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "deps.sync":
            return PolicyDecision.deny(
                rule_id="no-startup-sync", reason="startup dependency sync requires approval"
            )
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="prod", allow_runtime_deps=True),
        deps=["packaging"],
        middleware=[boundary_policy_middleware(policy, audit_log=audit)],
    )

    with pytest.raises(RuntimeError):
        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
                sync_deps=True,
            ):
                pass

    assert runtime.is_running is False
    assert ("boundary.policy.denied", "deps.sync") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]


@pytest.mark.asyncio
async def test_boundary_denied_stream_preserves_run_lifecycle_events(tmp_path: Path) -> None:
    audit = AuditLog()

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "code.run":
            return PolicyDecision.deny(rule_id="no-code", reason="code execution disabled")
        return PolicyDecision.allow(rule_id="allowed-boundary", reason="boundary action is allowed")

    runtime = Runtime(middleware=[boundary_policy_middleware(policy, audit_log=audit)])

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            async with session.stream('"blocked"', timeout=10.0) as stream:
                events = [event async for event in stream]

    assert [event.kind for event in events] == ["run.started", "run.completed"]
    assert events[0].data == {"code": '"blocked"', "timeout": 10.0}
    assert events[1].data["status"] == "error"
    assert events[1].data["error"]["kind"] == "policy_denied"


@pytest.mark.asyncio
async def test_runtime_health_probe_exercises_worker_without_closing_runtime() -> None:
    async with Runtime() as runtime:
        executor = LocalPython(python=sys.executable)
        healthy = await check_runtime_health(runtime, executor=executor)
        unhealthy = await check_runtime_health(runtime, executor=executor, probe_code="1 / 0")
        await runtime.artifacts.save("after-probe", "still open")
        assert await runtime.artifacts.load("after-probe") == "still open"
    assert healthy["status"] == "healthy"
    assert unhealthy["status"] == "unhealthy"
    assert unhealthy["error"]["kind"] == "execution"
