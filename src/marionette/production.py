from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from threading import Lock
from typing import Any
from uuid import uuid4

from marionette.boundary import BoundaryRequest


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    allowed: bool
    rule_id: str
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def allow(
        cls, *, rule_id: str, reason: str, metadata: dict[str, Any] | None = None
    ) -> PolicyDecision:
        return cls(allowed=True, rule_id=rule_id, reason=reason, metadata=dict(metadata or {}))

    @classmethod
    def deny(
        cls, *, rule_id: str, reason: str, metadata: dict[str, Any] | None = None
    ) -> PolicyDecision:
        return cls(allowed=False, rule_id=rule_id, reason=reason, metadata=dict(metadata or {}))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class PolicyDeniedError(PermissionError):
    kind = "policy_denied"

    def __init__(
        self, *, tool: str, decision: PolicyDecision, request_id: str | None = None
    ) -> None:
        self.tool = tool
        self.decision = decision
        self.request_id = request_id
        super().__init__(f"Policy denied tool call {tool}: {decision.rule_id}: {decision.reason}")

    @property
    def evidence(self) -> dict[str, Any]:
        return {
            "tool": self.tool,
            "request_id": self.request_id,
            "decision": self.decision.to_dict(),
        }


class BoundaryPolicyDeniedError(PermissionError):
    kind = "policy_denied"

    def __init__(
        self, *, action: str, decision: PolicyDecision, request_id: str | None = None
    ) -> None:
        self.action = action
        self.decision = decision
        self.request_id = request_id
        super().__init__(
            f"Policy denied boundary action {action}: {decision.rule_id}: {decision.reason}"
        )

    @property
    def evidence(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "request_id": self.request_id,
            "decision": self.decision.to_dict(),
        }


class AuditLog:
    def __init__(self) -> None:
        self._entries: list[dict[str, Any]] = []
        self._lock = Lock()

    def record(
        self,
        *,
        kind: str,
        request: Any,
        context: Any,
        decision: PolicyDecision | None = None,
        error: BaseException | None = None,
        arguments: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        action = str(request.name)
        entry = {
            "id": f"audit-{uuid4()}",
            "kind": kind,
            "timestamp": datetime.now(UTC).isoformat(),
            "tool": action,
            "action": action,
            "target": getattr(request, "target", None),
            "method": getattr(request, "method", None),
            "arguments": dict(arguments if arguments is not None else request.arguments),
            "caller": context.caller,
            "session_id": context.session_id,
            "request_id": request.request_id,
            "decision": None if decision is None else decision.to_dict(),
            "error": None
            if error is None
            else {"kind": type(error).__name__, "message": str(error)},
        }
        with self._lock:
            self._entries.append(entry)
        return entry

    def entries(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(entry) for entry in self._entries]


Policy = Callable[[Any, Any], PolicyDecision]
BoundaryRedactor = Callable[[BoundaryRequest], dict[str, Any]]


def policy_middleware(
    policy: Policy,
    *,
    audit_log: AuditLog | None = None,
    redact_arguments: BoundaryRedactor | None = None,
) -> Callable[[Any, Any, Any], Awaitable[Any]]:
    """Enforce a policy on either Runtime boundary calls or local ToolConfig calls.

    Attaching the returned middleware to ``Runtime(middleware=[...])`` guards
    code, artifacts, workflows, deps, and local tools via ``BoundaryRequest``.
    Attaching it to ``ToolConfig.local(..., middleware=[...])`` guards tool
    invocations via ``ToolRequest``.
    """

    def record(
        kind: str,
        request: Any,
        context: Any,
        decision: PolicyDecision,
        *,
        error: BaseException | None = None,
        arguments: dict[str, Any] | None = None,
    ) -> None:
        if audit_log is not None:
            audit_log.record(
                kind=kind,
                request=request,
                context=context,
                decision=decision,
                error=error,
                arguments=arguments,
            )

    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        is_boundary = isinstance(request, BoundaryRequest)
        prefix = "boundary" if is_boundary else "tool"
        arguments = (
            dict(request.arguments if redact_arguments is None else redact_arguments(request))
            if is_boundary
            else None
        )
        decision = policy(request, context)
        if not decision.allowed:
            record(f"{prefix}.policy.denied", request, context, decision, arguments=arguments)
            if is_boundary:
                raise BoundaryPolicyDeniedError(
                    action=request.name, request_id=request.request_id, decision=decision
                )
            raise PolicyDeniedError(
                tool=request.name, request_id=request.request_id, decision=decision
            )
        record(f"{prefix}.policy.allowed", request, context, decision, arguments=arguments)
        try:
            result = await call_next(request, context)
        except Exception as exc:
            record(
                f"{prefix}.call.failed",
                request,
                context,
                decision,
                error=exc,
                arguments=arguments,
            )
            raise
        record(f"{prefix}.call.completed", request, context, decision, arguments=arguments)
        return result

    return middleware


async def check_runtime_health(
    runtime: Any, *, executor: Any = None, probe_code: str = "1 + 1"
) -> dict[str, Any]:
    """Probe a runtime using an explicit executor, or its hosted server's executor."""
    from marionette.runtime import Runtime

    if isinstance(runtime, Runtime) and executor is None:
        raise TypeError("check_runtime_health requires an executor for a local Runtime")
    opened_here = not runtime.is_running
    try:
        if opened_here:
            await runtime.start()
        options = {} if executor is None else {"executor": executor}
        async with runtime.session(**options) as session:
            probe = await session.run(probe_code, timeout=10)
            if probe.status == "ok":
                tools = await session.tools.list()
        if probe.status != "ok":
            return {
                "status": "unhealthy",
                "error": None if probe.error is None else probe.error.to_dict(),
            }
        workflows = await runtime.workflows.list()
        dependencies = await runtime.deps.status()
        return {
            "status": "healthy",
            "tools": {"count": len(tools), "namespaces": [tool["name"] for tool in tools]},
            "workflows": {"count": len(workflows)},
            "dependencies": dependencies,
        }
    except Exception as exc:
        return {"status": "unhealthy", "error": {"kind": type(exc).__name__, "message": str(exc)}}
    finally:
        if opened_here:
            await runtime.close()
