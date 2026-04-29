from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from threading import Lock
from typing import Any
from uuid import uuid4

from marionette.tools import ToolContext, ToolRequest, ToolResult


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    allowed: bool
    rule_id: str
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def allow(cls, *, rule_id: str, reason: str, metadata: dict[str, Any] | None = None) -> PolicyDecision:
        return cls(allowed=True, rule_id=rule_id, reason=reason, metadata=dict(metadata or {}))

    @classmethod
    def deny(cls, *, rule_id: str, reason: str, metadata: dict[str, Any] | None = None) -> PolicyDecision:
        return cls(allowed=False, rule_id=rule_id, reason=reason, metadata=dict(metadata or {}))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class PolicyDeniedError(PermissionError):
    def __init__(self, *, tool: str, decision: PolicyDecision, request_id: str | None = None) -> None:
        self.tool = tool
        self.decision = decision
        self.request_id = request_id
        super().__init__(f"Policy denied tool call {tool}: {decision.rule_id}: {decision.reason}")

    @property
    def evidence(self) -> dict[str, Any]:
        return {"tool": self.tool, "request_id": self.request_id, "decision": self.decision.to_dict()}


class AuditLog:
    def __init__(self) -> None:
        self._entries: list[dict[str, Any]] = []
        self._lock = Lock()

    def record(
        self,
        *,
        kind: str,
        request: ToolRequest,
        context: ToolContext,
        decision: PolicyDecision | None = None,
        error: BaseException | None = None,
    ) -> dict[str, Any]:
        entry = {
            "id": f"audit-{uuid4()}",
            "kind": kind,
            "timestamp": datetime.now(UTC).isoformat(),
            "tool": request.name,
            "arguments": dict(request.arguments),
            "caller": context.caller,
            "session_id": context.session_id,
            "request_id": request.request_id,
            "decision": None if decision is None else decision.to_dict(),
            "error": None if error is None else {"kind": type(error).__name__, "message": str(error)},
        }
        with self._lock:
            self._entries.append(entry)
        return entry

    def entries(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(entry) for entry in self._entries]


Policy = Callable[[ToolRequest, ToolContext], PolicyDecision]
ToolNext = Callable[[ToolRequest, ToolContext], Awaitable[ToolResult]]


def policy_middleware(policy: Policy, *, audit_log: AuditLog) -> Callable[[ToolRequest, ToolContext, ToolNext], Awaitable[ToolResult]]:
    async def middleware(request: ToolRequest, context: ToolContext, call_next: ToolNext) -> ToolResult:
        decision = policy(request, context)
        if not decision.allowed:
            audit_log.record(kind="tool.policy.denied", request=request, context=context, decision=decision)
            raise PolicyDeniedError(tool=request.name, request_id=request.request_id, decision=decision)
        audit_log.record(kind="tool.policy.allowed", request=request, context=context, decision=decision)
        try:
            result = await call_next(request, context)
        except Exception as exc:
            audit_log.record(kind="tool.call.failed", request=request, context=context, decision=decision, error=exc)
            raise
        audit_log.record(kind="tool.call.completed", request=request, context=context, decision=decision)
        return result

    return middleware


async def check_runtime_health(runtime: Any, *, probe_code: str = "1 + 1") -> dict[str, Any]:
    opened_here = not runtime.is_running
    try:
        await runtime.start()
        probe = await runtime.run(probe_code)
        if probe.status != "ok":
            return {
                "status": "unhealthy",
                "error": None if probe.error is None else probe.error.to_dict(),
            }
        manifest = await runtime.tool_registry.manifest()
        tool_namespaces = sorted({str(tool["name"]).split(".", 1)[0] for tool in manifest.get("tools", [])})
        workflows = [] if runtime.workflows is None else runtime.workflows.list()
        deps = [] if runtime.deps is None else runtime.deps.list()
        capabilities = (
            runtime.executor.capabilities(runtime.sandbox)
            if hasattr(runtime.executor, "capabilities")
            else {"executor": type(runtime.executor).__name__}
        )
        storage = getattr(runtime, "storage", None)
        return {
            "status": "healthy",
            "storage": None
            if storage is None
            else {"type": type(storage).__name__, "workspace_id": getattr(storage, "workspace_id", None)},
            "tools": {"count": len(tool_namespaces), "namespaces": tool_namespaces},
            "workflows": {"count": len(workflows)},
            "dependencies": {
                "count": len(deps),
                "runtime_mutation": "enabled" if getattr(runtime.deps, "allow_runtime", False) else "disabled",
            },
            "executor": capabilities,
        }
    except Exception as exc:
        return {"status": "unhealthy", "error": {"kind": type(exc).__name__, "message": str(exc), "traceback": None}}
    finally:
        if opened_here:
            await runtime.close()
