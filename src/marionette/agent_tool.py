from __future__ import annotations

import asyncio
import json
import math
from collections.abc import AsyncGenerator, Mapping, Set
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import cache
from importlib.resources import files
from string import Template
from typing import TYPE_CHECKING, Any, Protocol, Self
from uuid import uuid4

from marionette.guest import encode_wire
from marionette.results import ErrorInfo, RunEvent, RunResult, RunStream
from marionette.services import Tools
from marionette.session import Session, SessionBusyError

if TYPE_CHECKING:
    from marionette.client import RemoteSession, RuntimeClient
    from marionette.executors.base import Executor
    from marionette.runtime import Runtime

_CODE_DESCRIPTION = "Python code to execute."

TOOL_TIMEOUT_SECONDS: float = 60.0
"""Default host-side deadline for every CodeExecutionTool run; agents cannot change it."""

_OPTIONAL_NAMESPACES = ("artifacts", "workflows", "deps")
_DEFAULT_NAMESPACES = frozenset(("tools", *_OPTIONAL_NAMESPACES))


class CodeSession(Protocol):
    async def run(self, code: str, *, timeout: float | None = None) -> RunResult: ...


def _validated_timeout(timeout: float) -> float:
    # bool is an int subclass; True is a footgun, not a one-second budget.
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a finite positive number of seconds")
    seconds = float(timeout)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("timeout must be a finite positive number of seconds")
    return seconds


@cache
def _load_guide(path: str) -> str:
    return files("marionette").joinpath(path).read_text(encoding="utf-8")


def agent_instructions(
    *,
    tool_name: str = "python_code",
    reset_tool_name: str | None = None,
    namespaces: Set[str] = _DEFAULT_NAMESPACES,
) -> str:
    """Return the Markdown usage guide for agents calling Marionette.

    Suitable for appending to an agent's system prompt or serving as an MCP
    resource, parameterized with the execution and optional reset tool names.
    """
    if not isinstance(namespaces, Set):
        raise TypeError("namespaces must be a set of namespace names")
    if not namespaces <= _DEFAULT_NAMESPACES:
        raise ValueError(f"Unknown namespaces: {namespaces - _DEFAULT_NAMESPACES}")
    if not isinstance(tool_name, str) or not tool_name.strip():
        raise ValueError("tool_name must be a non-empty string")
    if reset_tool_name is not None and (
        not isinstance(reset_tool_name, str) or not reset_tool_name.strip()
    ):
        raise ValueError("reset_tool_name must be a non-empty string or None")
    if reset_tool_name is not None:
        reset_guidance = (
            f"Call `{reset_tool_name}` after a timeout, or for a deliberate reset, "
            "to close the old session and start a fresh interpreter; variables "
            "and imports are lost. "
            "For Microsandbox, Modal, and Sprite, reset also replaces the "
            "VM/container, native tool processes, and guest disk."
        )
    else:
        reset_guidance = (
            "Open a replacement session after a timeout to start a fresh "
            "interpreter; variables and imports are lost. For Microsandbox, Modal, and "
            "Sprite, a new session also provisions a fresh VM/container, "
            "native tool processes, and guest disk."
        )
    enabled = [name for name in _OPTIONAL_NAMESPACES if name in namespaces]
    guides = "".join(_load_guide(f"guides/{name}.md") + "\n" for name in enabled)
    return Template(_load_guide("getting_started.md")).substitute(
        tool_name=tool_name,
        namespaces=", ".join(f"`{name}`" for name in ["tools", *enabled]),
        namespace_guides=guides,
        reset_guidance=reset_guidance,
    )


def _positive_int(value: int | None, *, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer or None")
    return value


@dataclass(frozen=True, slots=True)
class OutputBudget:
    """Opt-in byte budgets for CodeExecutionTool outputs with automatic artifact spilling."""

    max_value_bytes: int | None = None
    max_stdout_bytes: int | None = None
    max_stderr_bytes: int | None = None
    artifact_prefix: str = "_outputs"
    preview_chars: int = 1000

    def __post_init__(self) -> None:
        _positive_int(self.max_value_bytes, name="max_value_bytes")
        _positive_int(self.max_stdout_bytes, name="max_stdout_bytes")
        _positive_int(self.max_stderr_bytes, name="max_stderr_bytes")
        _positive_int(self.preview_chars, name="preview_chars")
        prefix = self.artifact_prefix.strip("/")
        if not prefix or ".." in prefix.split("/"):
            raise ValueError("artifact_prefix must be a non-empty relative path without '..'")
        object.__setattr__(self, "artifact_prefix", prefix)

    def _validate_namespaces(self, namespaces: frozenset[str]) -> None:
        if "artifacts" not in namespaces:
            raise ValueError("OutputBudget requires artifacts to store oversized results")


def _truncate_text(text: str, *, max_chars: int, max_bytes: int) -> str:
    limit_chars = min(max_chars, max_bytes)
    suffix = "..."
    if limit_chars <= len(suffix):
        return text[:limit_chars]
    candidate = text[: limit_chars - len(suffix)] + suffix
    while len(candidate.encode("utf-8")) > max_bytes and len(candidate) > len(suffix):
        candidate = candidate[: max(0, len(candidate) - len(suffix) - 1)] + suffix
    return candidate


def _value_preview(
    value: Any, *, artifact_name: str | None, byte_size: int, preview_chars: int
) -> dict[str, Any]:
    base: dict[str, Any] = {"_truncated": True, "type": type(value).__name__, "bytes": byte_size}
    if artifact_name:
        base["artifact"] = artifact_name
    if isinstance(value, list):
        sample: list[Any] = []
        used = 0
        for item in value[:3]:
            rendered = json.dumps(encode_wire(item), default=str)
            if used + len(rendered) > preview_chars:
                break
            sample.append(item)
            used += len(rendered)
        base["length"] = len(value)
        if sample:
            base["sample"] = sample
        elif value:
            base["preview"] = _truncate_text(
                json.dumps(encode_wire(value[0]), default=str),
                max_chars=preview_chars,
                max_bytes=preview_chars,
            )
        return base
    if isinstance(value, dict):
        keys: list[str] = []
        used = 0
        for raw_key in list(value)[:20]:
            key = str(raw_key)
            if used + len(key) > preview_chars and keys:
                break
            if len(key) > preview_chars:
                keys.append(_truncate_text(key, max_chars=preview_chars, max_bytes=preview_chars))
                break
            keys.append(key)
            used += len(key)
        base["key_count"] = len(value)
        base["keys"] = keys
        return base
    base["preview"] = _truncate_text(str(value), max_chars=preview_chars, max_bytes=preview_chars)
    return base


def _artifacts_facade(session: Any) -> Any:
    runtime = getattr(session, "runtime", None)
    if runtime is not None and hasattr(runtime, "artifacts"):
        return runtime.artifacts
    client = getattr(session, "client", None)
    if client is not None and hasattr(client, "artifacts"):
        return client.artifacts
    return None


async def _save_spilled_artifact(session: Any, *, name: str, data: Any, description: str) -> None:
    """Persist a spilled output while preserving the originating session's principal/context."""
    inner = getattr(session, "session", None)
    active_session = inner if inner is not None else session
    session_id = getattr(active_session, "id", None) or None
    context = getattr(active_session, "context", None) or getattr(session, "context", None)

    runtime = getattr(session, "runtime", None)
    if runtime is not None and hasattr(runtime, "call"):
        from marionette.client import RuntimeClient

        if isinstance(runtime, RuntimeClient):
            await runtime.call(
                "artifacts",
                "save",
                {"name": name, "data": data, "description": description, "metadata": {}},
                session_id=session_id,
                caller="sdk",
            )
            return
        await runtime.call(
            "artifacts",
            "save",
            {"name": name, "data": data, "description": description, "metadata": {}},
            session_id=session_id,
            caller="output_spill",
            metadata=context,
        )
        return
    client = getattr(session, "client", None)
    if client is not None and hasattr(client, "call"):
        await client.call(
            "artifacts",
            "save",
            {"name": name, "data": data, "description": description, "metadata": {}},
            session_id=session_id,
            caller="sdk",
        )
        return
    artifacts = _artifacts_facade(session)
    if artifacts is None:
        raise RuntimeError("No durable artifact store is available on this session")
    await artifacts.save(name, data, description=description)


async def _apply_output_budget(
    payload: dict[str, Any],
    result: RunResult,
    budget: OutputBudget,
    *,
    session: Any,
) -> dict[str, Any]:
    run_tag = uuid4().hex[:12]
    spilled: dict[str, dict[str, Any]] = {}

    async def spill_field(
        field_name: str, raw_data: Any, *, byte_size: int, extension: str
    ) -> str | None:
        artifact_name = f"{budget.artifact_prefix}/{run_tag}-{field_name}.{extension}"
        try:
            await _save_spilled_artifact(
                session,
                name=artifact_name,
                data=raw_data,
                description=f"Auto-spilled {field_name} exceeding output budget ({byte_size} bytes)",
            )
        except Exception as exc:
            spilled[field_name] = {"error": str(exc), "bytes": byte_size}
            return None
        spilled[field_name] = {
            "artifact": artifact_name,
            "bytes": byte_size,
            "hint": f"await artifacts.load({artifact_name!r})",
        }
        return artifact_name

    if budget.max_value_bytes is not None and result.value is not None:
        encoded_value = json.dumps(
            encode_wire(result.value), separators=(",", ":"), default=str
        ).encode("utf-8")
        if len(encoded_value) > budget.max_value_bytes:
            if isinstance(result.value, bytes):
                extension = "bin"
                spill_payload: Any = result.value
            elif isinstance(result.value, (dict, list)):
                extension = "json"
                spill_payload = encode_wire(result.value)
            else:
                extension = "txt"
                spill_payload = result.value
            artifact_name = await spill_field(
                "value", spill_payload, byte_size=len(encoded_value), extension=extension
            )
            payload["value"] = _value_preview(
                result.value,
                artifact_name=artifact_name,
                byte_size=len(encoded_value),
                preview_chars=budget.preview_chars,
            )

    for stream_name, limit in (
        ("stdout", budget.max_stdout_bytes),
        ("stderr", budget.max_stderr_bytes),
    ):
        if limit is None:
            continue
        text = str(payload.get(stream_name) or "")
        encoded = text.encode("utf-8")
        if len(encoded) > limit:
            await spill_field(stream_name, text, byte_size=len(encoded), extension="txt")
            payload[stream_name] = _truncate_text(
                text, max_chars=budget.preview_chars, max_bytes=limit
            )

    if spilled:
        payload["spilled"] = spilled
    return payload


@dataclass(slots=True)
class CodeExecutionTool:
    """A framework adapter borrowing an already-open session; it never owns resources.

    Tools borrowed from the same session queue concurrent calls. The deadline
    is a host property: one timeout applies to every run and stays
    out of the agent-facing input schema, so callers cannot extend it.
    """

    session: CodeSession
    name: str = "python_code"
    description: str | None = None
    timeout: float = TOOL_TIMEOUT_SECONDS
    include_events: bool = False
    output_budget: OutputBudget | None = None

    def __post_init__(self) -> None:
        if self.description is None:
            self.description = (
                "Execute Python in a persistent session with access to approved tools."
            )
        self.timeout = _validated_timeout(self.timeout)
        # A hosted agent learns its namespaces on the first successful open.
        if isinstance(self.session, AgentSession) and self.session._namespaces is None:
            return
        if self.output_budget is not None:
            self.output_budget._validate_namespaces(self._namespaces)

    @property
    def _namespaces(self) -> frozenset[str]:
        from marionette.client import RemoteSession

        if isinstance(self.session, (Session, RemoteSession, AgentSession)):
            return self.session.namespaces
        return _DEFAULT_NAMESPACES

    @property
    def input_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": _CODE_DESCRIPTION},
            },
            "required": ["code"],
            "additionalProperties": False,
        }

    @property
    def instructions(self) -> str:
        """Markdown guide describing Marionette's namespaces for this tool."""
        return agent_instructions(tool_name=self.name, namespaces=self._namespaces)

    async def __call__(self, *, code: str) -> dict[str, Any]:
        return await self.call(code=code)

    async def call(self, *, code: str) -> dict[str, Any]:
        from marionette.client import RemoteSession

        if self.output_budget is not None:
            self.output_budget._validate_namespaces(self._namespaces)

        # Frameworks can dispatch several calls in one turn. All tools borrowing
        # the same interpreter must queue together. AgentSession already serializes
        # execution with reset, while direct Session.run() still rejects overlap.
        if isinstance(self.session, (Session, RemoteSession)):
            async with self.session._borrowed_tool_lock:
                result = await self.session.run(code, timeout=self.timeout)
        else:
            result = await self.session.run(code, timeout=self.timeout)
        payload = serialize_run_result(result, include_events=self.include_events)
        if self.output_budget is not None:
            payload = await _apply_output_budget(
                payload, result, self.output_budget, session=self.session
            )
        return payload


@dataclass(slots=True)
class ResetSessionTool:
    """A framework adapter exposing explicit interpreter replacement for an AgentSession."""

    agent_session: AgentSession
    name: str = "reset_session"
    description: str = (
        "Close the current Python interpreter and start a fresh session, including after a timeout. "
        "Session variables and imports are discarded."
    )

    @property
    def input_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        }

    async def __call__(self) -> dict[str, Any]:
        return await self.call()

    async def call(self) -> dict[str, Any]:
        await self.agent_session.reset()
        return {
            "status": "reset",
            "message": "Started a fresh Python session; previous variables and imports were cleared.",
        }


class AgentSession:
    """Manage a serialized, resettable interpreter session for agent tool loops.

    Serializes execution and explicit replacement under a single lock so no call
    races with session teardown. Timeouts still retire the active session rather
    than silently resetting it; callers or agents recover via :meth:`reset` or
    :attr:`reset_tool`.
    """

    def __init__(
        self,
        runtime_or_client: Runtime | RuntimeClient,
        *,
        executor: Executor | None = None,
        timeout: float = TOOL_TIMEOUT_SECONDS,
        sync_deps: bool = True,
        include_events: bool = False,
        tool_name: str = "python_code",
        tool_description: str | None = None,
        reset_tool_name: str = "reset_session",
        context: Mapping[str, Any] | None = None,
        output_budget: OutputBudget | None = None,
    ) -> None:
        from marionette.boundary import validate_session_context
        from marionette.client import RuntimeClient

        self.timeout = _validated_timeout(timeout)
        self.context = validate_session_context(context)
        self.output_budget = output_budget
        self._namespaces: frozenset[str] | None = None
        if isinstance(runtime_or_client, RuntimeClient):
            if executor is not None:
                raise ValueError(
                    "executor cannot be provided with a RuntimeClient; "
                    "the hosted satellite selects its own executor"
                )
            if not sync_deps:
                raise ValueError(
                    "sync_deps cannot be disabled with a RuntimeClient; "
                    "the hosted satellite controls dependency sync"
                )
        elif executor is None:
            raise ValueError(
                "AgentSession requires an explicit executor for a local Runtime "
                "(for example executor=LocalPython())"
            )
        else:
            self._namespaces = runtime_or_client.namespaces
        self.runtime = runtime_or_client
        self.executor = executor
        self.sync_deps = sync_deps
        self.include_events = include_events
        self._tool_name = tool_name
        self._tool_description = tool_description
        self._reset_tool_name = reset_tool_name
        self._lock = asyncio.Lock()
        self._owner: asyncio.Task[Any] | None = None
        self._session: Session | RemoteSession | None = None
        self.tools = Tools(self._call_tools)
        self._execution_tool = CodeExecutionTool(
            self,
            name=tool_name,
            description=tool_description,
            timeout=self.timeout,
            include_events=include_events,
            output_budget=output_budget,
        )
        self._reset_tool = ResetSessionTool(self, name=reset_tool_name)

    @property
    def session(self) -> Session | RemoteSession | None:
        return self._session

    @property
    def is_running(self) -> bool:
        return self._session is not None and bool(self._session.is_running)

    @property
    def execution_tool(self) -> CodeExecutionTool:
        return self._execution_tool

    @property
    def reset_tool(self) -> ResetSessionTool:
        return self._reset_tool

    @property
    def namespaces(self) -> frozenset[str]:
        if self._namespaces is None:
            raise RuntimeError("Start the agent session to discover the satellite's namespaces")
        return self._namespaces

    @property
    def instructions(self) -> str:
        return agent_instructions(
            tool_name=self._tool_name,
            reset_tool_name=self._reset_tool_name,
            namespaces=self.namespaces,
        )

    def as_tools(self) -> tuple[CodeExecutionTool, ResetSessionTool]:
        return (self._execution_tool, self._reset_tool)

    @asynccontextmanager
    async def _serialized(self) -> AsyncGenerator[None]:
        # A stream yields control to its caller while still holding the lock.
        # Waiting for that same caller to exit the stream would deadlock.
        task = asyncio.current_task()
        if task is not None and task is self._owner:
            raise SessionBusyError("Exit the current operation before reusing the agent session")
        async with self._lock:
            self._owner = task
            try:
                yield
            finally:
                self._owner = None

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> Self:
        async with self._serialized():
            if self._session is None:
                await self._open_unlocked()
        return self

    async def reset(self) -> None:
        """Close the active session (if any) and start a fresh interpreter."""
        async with self._serialized():
            await self._close_unlocked()
            await self._open_unlocked()

    @asynccontextmanager
    async def _operation(self) -> AsyncGenerator[Session | RemoteSession]:
        async with self._serialized():
            if self._session is None:
                raise RuntimeError(
                    "No interpreter is available; start or reset the AgentSession first"
                )
            yield self._session

    def _deadline(self, timeout: float | None) -> float:
        return self.timeout if timeout is None else _validated_timeout(timeout)

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        async with self._operation() as session:
            return await session.run(code, timeout=self._deadline(timeout))

    @asynccontextmanager
    async def stream(self, code: str, *, timeout: float | None = None) -> AsyncGenerator[RunStream]:
        """Hold the interpreter until the stream is exhausted or closed."""
        async with self._operation() as session:
            async with session.stream(code, timeout=self._deadline(timeout)) as stream:
                yield stream

    async def invoke_workflow(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
        **kwargs: Any,
    ) -> RunResult:
        async with self._operation() as session:
            return await session.invoke_workflow(
                name, arguments, timeout=self._deadline(timeout), **kwargs
            )

    async def cancel(self) -> None:
        """Interrupt the active run without waiting behind it or resetting the interpreter."""
        session = self._session
        if session is not None:
            await session.cancel()

    async def _call_tools(self, target: str, method: str, arguments: dict[str, Any]) -> Any:
        async with self._operation() as session:
            return await session._call_tools(target, method, arguments)

    async def close(self) -> None:
        async with self._serialized():
            await self._close_unlocked()

    async def _open_unlocked(self) -> None:
        from marionette.client import RuntimeClient

        if isinstance(self.runtime, RuntimeClient):
            session = self.runtime.session(context=self.context or None)
        else:
            assert self.executor is not None
            session = self.runtime.session(
                executor=self.executor, sync_deps=self.sync_deps, context=self.context or None
            )
        await session.start()
        if self.output_budget is not None:
            try:
                self.output_budget._validate_namespaces(session.namespaces)
            except ValueError:
                await session.close()
                raise
        self._namespaces = session.namespaces
        self._session = session

    async def _close_unlocked(self) -> None:
        if self._session is not None:
            session = self._session
            self._session = None
            await session.close()


def serialize_run_result(result: RunResult, *, include_events: bool = False) -> dict[str, Any]:
    """Compact payload by default; the event log is diagnostic and opt-in."""
    payload: dict[str, Any] = {
        "status": result.status,
        "value": result.value,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "error": serialize_error(result.error),
    }
    if result.pending_approval is not None:
        payload["pending_approval"] = dict(result.pending_approval)
    if include_events:
        payload["events"] = [serialize_event(event) for event in result.events]
    return payload


def serialize_error(error: ErrorInfo | None) -> dict[str, Any] | None:
    return None if error is None else error.to_dict()


def serialize_event(event: RunEvent) -> dict[str, Any]:
    return {"kind": event.kind, "data": event.data, "timestamp": event.timestamp}
