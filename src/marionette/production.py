from __future__ import annotations

import asyncio
import inspect
import json
import logging
import math
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from marionette.approvals import (
    ApprovalManager,
    ApprovalRequiredError,
    ApprovalStore,
    canonical_arguments_hash,
)
from marionette.boundary import (
    BoundaryRequest,
    pause_execution_timeout,
)


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    allowed: bool
    rule_id: str
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)
    requires_approval: bool = False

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

    @classmethod
    def require_approval(
        cls, *, rule_id: str, reason: str, metadata: dict[str, Any] | None = None
    ) -> PolicyDecision:
        return cls(
            allowed=False,
            rule_id=rule_id,
            reason=reason,
            metadata=dict(metadata or {}),
            requires_approval=True,
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        if not self.requires_approval:
            payload.pop("requires_approval", None)
        return payload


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


@runtime_checkable
class AuditSink(Protocol):
    def write(self, entry: dict[str, Any]) -> None: ...


class JsonlAuditSink:
    """Append structured audit entries as UTF-8 JSON Lines."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path).expanduser().resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = Lock()

    def write(self, entry: dict[str, Any]) -> None:
        line = json.dumps(entry, sort_keys=True, default=str) + "\n"
        with self._lock:
            flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
            fd = os.open(self.path, flags, 0o600)
            try:
                if os.name == "posix":
                    os.fchmod(fd, 0o600)
            except BaseException:
                os.close(fd)
                raise
            with os.fdopen(fd, "a", encoding="utf-8") as handle:
                handle.write(line)


class LoggingAuditSink:
    """Emit structured audit entries through Python's standard logging module."""

    def __init__(self, *, logger_name: str = "marionette.audit", level: int = logging.INFO) -> None:
        self.logger = logging.getLogger(logger_name)
        self.level = level

    def write(self, entry: dict[str, Any]) -> None:
        self.logger.log(self.level, "%s", json.dumps(entry, sort_keys=True, default=str))


def _otel_trace() -> Any:
    try:
        from opentelemetry import trace
    except ImportError as exc:
        raise ImportError(
            'OpenTelemetry support requires the optional extra: pip install "marionette[otel]"'
        ) from exc
    return trace


class OpenTelemetryAuditSink:
    """Record AuditLog entries as span events on the currently active OpenTelemetry span."""

    def __init__(self, *, span_getter: Callable[[], Any] | None = None) -> None:
        self._span_getter = span_getter

    def write(self, entry: dict[str, Any]) -> None:
        span = (
            self._span_getter()
            if self._span_getter is not None
            else _otel_trace().get_current_span()
        )
        if span is None or (hasattr(span, "is_recording") and not span.is_recording()):
            return
        attributes: dict[str, Any] = {
            "marionette.audit.id": str(entry.get("id") or ""),
            "marionette.action": str(entry.get("action") or ""),
            "marionette.session_id": str(entry.get("session_id") or ""),
            "marionette.caller": str(entry.get("caller") or ""),
        }
        if entry.get("execution_id") is not None:
            attributes["marionette.execution_id"] = str(entry["execution_id"])
        decision = entry.get("decision")
        if isinstance(decision, Mapping):
            attributes["marionette.policy.allowed"] = bool(decision.get("allowed"))
            if decision.get("rule_id"):
                attributes["marionette.policy.rule_id"] = str(decision["rule_id"])
            metadata = decision.get("metadata")
            if isinstance(metadata, Mapping) and metadata.get("approver"):
                attributes["marionette.approval.approver"] = str(metadata["approver"])
        error = entry.get("error")
        if isinstance(error, Mapping) and error.get("kind"):
            attributes["marionette.error.kind"] = str(error["kind"])
        span.add_event(str(entry.get("kind") or "marionette.audit"), attributes=attributes)


def opentelemetry_middleware(
    *,
    tracer: Any | None = None,
    tracer_name: str = "marionette",
    record_context_keys: Sequence[str] = ("user_id", "tenant_id"),
) -> Callable[[Any, Any, Any], Awaitable[Any]]:
    """Wrap Runtime boundary or ToolConfig calls in OpenTelemetry spans.

    Accepts a caller-supplied OpenTelemetry ``Tracer`` or lazily resolves one via
    ``opentelemetry.trace.get_tracer(tracer_name)`` when ``marionette[otel]`` is
    installed. Records non-secret execution/session attributes and exceptions.
    """
    resolved_tracer = tracer if tracer is not None else _otel_trace().get_tracer(tracer_name)
    context_keys = tuple(record_context_keys)

    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        is_boundary = isinstance(request, BoundaryRequest)
        tool_name: str | None = None
        if is_boundary and request.target == "tools" and request.method == "call":
            tool_name = str(request.arguments.get("name") or "")
            span_name = f"marionette.tools.{tool_name}" if tool_name else "marionette.tools.call"
        elif not is_boundary:
            tool_name = str(request.name)
            span_name = f"marionette.tool.{tool_name}"
        else:
            span_name = f"marionette.{request.name}"

        attributes: dict[str, Any] = {
            "marionette.action": str(request.name),
            "marionette.session_id": str(context.session_id),
            "marionette.caller": str(context.caller),
        }
        execution_id = getattr(context, "execution_id", None)
        if execution_id is not None:
            attributes["marionette.execution_id"] = str(execution_id)
        if tool_name:
            attributes["marionette.tool"] = tool_name
        ctx_meta = getattr(context, "metadata", {}) or {}
        for key in context_keys:
            if key in ctx_meta and ctx_meta[key] is not None:
                value = ctx_meta[key]
                attributes[f"marionette.context.{key}"] = (
                    value if isinstance(value, (bool, int, float, str)) else str(value)
                )

        with resolved_tracer.start_as_current_span(span_name, attributes=attributes) as span:
            try:
                return await call_next(request, context)
            except Exception as exc:
                if hasattr(span, "record_exception"):
                    span.record_exception(exc)
                if hasattr(span, "set_status"):
                    try:
                        from opentelemetry.trace import Status, StatusCode

                        span.set_status(Status(StatusCode.ERROR, str(exc)))
                    except ImportError:
                        pass
                raise

    return middleware


class AuditLog:
    def __init__(
        self,
        *,
        sink: AuditSink | Callable[[dict[str, Any]], None] | None = None,
        retain_entries: bool = True,
    ) -> None:
        self._entries: list[dict[str, Any]] = []
        self._lock = Lock()
        self._sink = sink
        self._retain_entries = retain_entries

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
        context_metadata = dict(getattr(context, "metadata", {}) or {})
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
            "execution_id": getattr(context, "execution_id", None),
            "context": context_metadata,
            "request_id": request.request_id,
            "decision": None if decision is None else decision.to_dict(),
            "error": None
            if error is None
            else {"kind": type(error).__name__, "message": str(error)},
        }
        if self._retain_entries:
            with self._lock:
                self._entries.append(entry)
        if self._sink is not None:
            if isinstance(self._sink, AuditSink):
                self._sink.write(dict(entry))
            else:
                self._sink(dict(entry))
        return entry

    def entries(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(entry) for entry in self._entries]


Policy = Callable[[Any, Any], PolicyDecision | Awaitable[PolicyDecision]]
ApprovalHandler = Callable[
    [Any, Any, PolicyDecision],
    PolicyDecision | bool | Awaitable[PolicyDecision | bool],
]
BoundaryRedactor = Callable[[BoundaryRequest], dict[str, Any]]


def _as_approval_manager(
    approval_store: ApprovalManager | ApprovalStore | None,
) -> ApprovalManager | None:
    if approval_store is None:
        return None
    if isinstance(approval_store, ApprovalManager):
        return approval_store
    return ApprovalManager(approval_store)


def _raise_policy_denied(*, is_boundary: bool, request: Any, decision: PolicyDecision) -> None:
    if is_boundary:
        raise BoundaryPolicyDeniedError(
            action=request.name, request_id=request.request_id, decision=decision
        )
    raise PolicyDeniedError(tool=request.name, request_id=request.request_id, decision=decision)


def policy_middleware(
    policy: Policy,
    *,
    audit_log: AuditLog | None = None,
    redact_arguments: BoundaryRedactor | None = None,
    on_approval: ApprovalHandler | None = None,
    approval_timeout: float | None = None,
    approval_store: ApprovalManager | ApprovalStore | None = None,
    match_context_keys: Sequence[str] = (),
    approval_expires_in: float | None = None,
) -> Callable[[Any, Any, Any], Awaitable[Any]]:
    """Enforce sync or async policy on Runtime boundary or local ToolConfig calls.

    Supports two human-in-the-loop approval modes when policy returns
    ``PolicyDecision.require_approval(...)``:

    - Interactive (``on_approval`` provided): pauses the active session's
      compute timeout while awaiting the approval callback, then resumes.
    - Durable async (``approval_store`` provided): atomically consumes a
      matching approved grant if present, or persists a pending
      :class:`ApprovalRequest` and raises :class:`ApprovalRequiredError`.
    """
    if on_approval is not None and approval_store is not None:
        raise ValueError(
            "on_approval and approval_store are mutually exclusive; choose either "
            "interactive approval (on_approval) or durable async approval (approval_store)"
        )
    if approval_timeout is not None and (
        isinstance(approval_timeout, bool)
        or not isinstance(approval_timeout, (int, float))
        or not math.isfinite(float(approval_timeout))
        or float(approval_timeout) <= 0
    ):
        raise ValueError("approval_timeout must be a finite positive number of seconds or None")
    approvals = _as_approval_manager(approval_store)
    match_keys = tuple(match_context_keys)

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

    async def resolve_interactive_approval(
        request: Any, context: Any, decision: PolicyDecision
    ) -> PolicyDecision:
        assert on_approval is not None
        with pause_execution_timeout():
            try:
                async with asyncio.timeout(approval_timeout):
                    outcome = on_approval(request, context, decision)
                    if inspect.isawaitable(outcome):
                        outcome = await outcome
            except TimeoutError:
                return PolicyDecision.deny(
                    rule_id=decision.rule_id,
                    reason="Approval timed out before a human decision was recorded",
                    metadata=dict(decision.metadata),
                )
        if isinstance(outcome, PolicyDecision):
            return outcome
        if outcome is True:
            return PolicyDecision.allow(
                rule_id=decision.rule_id,
                reason=f"Approved: {decision.reason}",
                metadata=dict(decision.metadata),
            )
        return PolicyDecision.deny(
            rule_id=decision.rule_id,
            reason=f"Denied: {decision.reason}",
            metadata=dict(decision.metadata),
        )

    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        is_boundary = isinstance(request, BoundaryRequest)
        prefix = "boundary" if is_boundary else "tool"
        arguments = (
            dict(request.arguments if redact_arguments is None else redact_arguments(request))
            if is_boundary
            else None
        )
        raw_decision = policy(request, context)
        decision = await raw_decision if inspect.isawaitable(raw_decision) else raw_decision

        if decision.requires_approval:
            if on_approval is not None:
                decision = await resolve_interactive_approval(request, context, decision)
                if not decision.allowed:
                    record(
                        f"{prefix}.policy.denied", request, context, decision, arguments=arguments
                    )
                    _raise_policy_denied(
                        is_boundary=is_boundary, request=request, decision=decision
                    )
                record(
                    f"{prefix}.approval.granted", request, context, decision, arguments=arguments
                )
            elif approvals is not None:
                context_meta = dict(getattr(context, "metadata", {}) or {})
                matched = approvals.consume_matching(
                    action=request.name,
                    arguments=request.arguments,
                    rule_id=decision.rule_id,
                    context=context_meta,
                    match_context_keys=match_keys,
                )
                if matched is not None:
                    decision = PolicyDecision.allow(
                        rule_id=decision.rule_id,
                        reason=f"Approved by {matched.approver}",
                        metadata={
                            **decision.metadata,
                            "approval_id": matched.id,
                            "approver": matched.approver,
                            "decision_note": matched.decision_note,
                        },
                    )
                    record(
                        f"{prefix}.approval.consumed",
                        request,
                        context,
                        decision,
                        arguments=arguments,
                    )
                else:
                    stored_arguments = (
                        arguments if arguments is not None else dict(request.arguments)
                    )
                    pending = approvals.create(
                        action=request.name,
                        arguments=stored_arguments,
                        arguments_hash=canonical_arguments_hash(request.name, request.arguments),
                        rule_id=decision.rule_id,
                        reason=decision.reason,
                        caller=context.caller,
                        session_id=context.session_id,
                        execution_id=getattr(context, "execution_id", None),
                        context=context_meta,
                        metadata=decision.metadata,
                        expires_in=approval_expires_in,
                    )
                    record(
                        f"{prefix}.approval.requested",
                        request,
                        context,
                        PolicyDecision.require_approval(
                            rule_id=decision.rule_id,
                            reason=decision.reason,
                            metadata={**decision.metadata, "approval_id": pending.id},
                        ),
                        arguments=arguments,
                    )
                    raise ApprovalRequiredError(approval=pending, decision=decision)
            else:
                record(f"{prefix}.policy.denied", request, context, decision, arguments=arguments)
                _raise_policy_denied(is_boundary=is_boundary, request=request, decision=decision)
        elif not decision.allowed:
            record(f"{prefix}.policy.denied", request, context, decision, arguments=arguments)
            _raise_policy_denied(is_boundary=is_boundary, request=request, decision=decision)
        else:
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


def call_budget_middleware(
    *,
    max_calls_per_run: int | None = None,
    per_namespace: Mapping[str, int] | None = None,
    audit_log: AuditLog | None = None,
) -> Callable[[Any, Any, Any], Awaitable[Any]]:
    """Bound tool call fan-out per execution using ``context.execution_id``."""
    if max_calls_per_run is not None and (
        isinstance(max_calls_per_run, bool) or max_calls_per_run <= 0
    ):
        raise ValueError("max_calls_per_run must be a positive integer or None")
    namespace_limits: dict[str, int] = {}
    for namespace, limit in (per_namespace or {}).items():
        if isinstance(limit, bool) or limit <= 0:
            raise ValueError(f"per_namespace limit for {namespace!r} must be a positive integer")
        namespace_limits[str(namespace)] = int(limit)

    lock = Lock()
    session_buckets: dict[str, str] = {}
    totals: dict[str, int] = {}
    ns_counts: dict[str, dict[str, int]] = {}

    async def middleware(request: Any, context: Any, call_next: Any) -> Any:
        is_boundary = isinstance(request, BoundaryRequest)
        if is_boundary:
            if request.target != "tools" or request.method != "call":
                return await call_next(request, context)
            tool_name = str(request.arguments.get("name") or "")
        else:
            tool_name = str(request.name)
        namespace = tool_name.rsplit(".", 1)[0] if "." in tool_name else tool_name
        execution_id = getattr(context, "execution_id", None)
        bucket = execution_id or context.session_id

        denied_reason: str | None = None
        with lock:
            # Each session runs only one execution at a time, so when a session moves
            # to a new execution_id we can evict its finished bucket cleanly.
            if execution_id is not None:
                previous = session_buckets.get(context.session_id)
                if previous is not None and previous != execution_id:
                    totals.pop(previous, None)
                    ns_counts.pop(previous, None)
                session_buckets[context.session_id] = execution_id
            bucket_namespaces = ns_counts.setdefault(bucket, {})
            next_total = totals.get(bucket, 0) + 1
            next_ns = bucket_namespaces.get(namespace, 0) + 1
            if max_calls_per_run is not None and next_total > max_calls_per_run:
                denied_reason = (
                    f"Tool call budget exceeded ({max_calls_per_run} calls allowed per run)"
                )
            elif namespace in namespace_limits and next_ns > namespace_limits[namespace]:
                denied_reason = (
                    f"Tool call budget exceeded for namespace {namespace!r} "
                    f"({namespace_limits[namespace]} calls allowed per run)"
                )
            else:
                totals[bucket] = next_total
                bucket_namespaces[namespace] = next_ns

        if denied_reason is not None:
            decision = PolicyDecision.deny(
                rule_id="call_budget_exceeded",
                reason=denied_reason,
                metadata={"tool": tool_name, "namespace": namespace},
            )
            if audit_log is not None:
                prefix = "boundary" if is_boundary else "tool"
                audit_log.record(
                    kind=f"{prefix}.policy.denied",
                    request=request,
                    context=context,
                    decision=decision,
                )
            _raise_policy_denied(is_boundary=is_boundary, request=request, decision=decision)

        return await call_next(request, context)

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
                namespaces = session.namespaces
        if probe.status != "ok":
            return {
                "status": "unhealthy",
                "error": None if probe.error is None else probe.error.to_dict(),
            }
        report = {
            "status": "healthy",
            "tools": {"count": len(tools), "namespaces": [tool["name"] for tool in tools]},
        }
        if "workflows" in namespaces:
            report["workflows"] = {"count": len(await runtime.workflows.list())}
        if "deps" in namespaces:
            report["dependencies"] = await runtime.deps.status()
        return report
    except Exception as exc:
        return {"status": "unhealthy", "error": {"kind": type(exc).__name__, "message": str(exc)}}
    finally:
        if opened_here:
            await runtime.close()
