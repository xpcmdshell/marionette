from __future__ import annotations

import asyncio
import math
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files
from typing import Any, Protocol, Self

from marionette.results import ErrorInfo, RunEvent, RunResult

TOOL_TIMEOUT_SECONDS: float = 60.0
"""Default host-side deadline for every CodeExecutionTool run; agents cannot change it."""

_GETTING_STARTED_TEMPLATE: str | None = None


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


def _load_getting_started_template() -> str:
    global _GETTING_STARTED_TEMPLATE
    if _GETTING_STARTED_TEMPLATE is None:
        _GETTING_STARTED_TEMPLATE = (
            files("marionette").joinpath("getting_started.md").read_text(encoding="utf-8")
        )
    return _GETTING_STARTED_TEMPLATE


def agent_instructions(
    *, tool_name: str = "python_code", reset_tool_name: str | None = None
) -> str:
    """Return the Markdown usage guide for agents calling Marionette.

    Suitable for appending to an agent's system prompt or serving as an MCP
    resource, parameterized with the execution and optional reset tool names.
    """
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
            "and imports are lost, while persisted artifacts and workflows remain. "
            "For Microsandbox, Modal, and Sprite, reset also replaces the "
            "VM/container, native tool processes, and guest disk."
        )
    else:
        reset_guidance = (
            "Open a replacement session after a timeout to start a fresh "
            "interpreter; variables and imports are lost, while persisted "
            "artifacts and workflows remain. For Microsandbox, Modal, and "
            "Sprite, a new session also provisions a fresh VM/container, "
            "native tool processes, and guest disk."
        )
    template = _load_getting_started_template()
    return template.replace("{tool_name}", tool_name).replace("{reset_guidance}", reset_guidance)


@dataclass(slots=True)
class CodeExecutionTool:
    """A framework adapter borrowing an already-open session; it never owns resources.

    The deadline is a host property: one timeout applies to every run and stays
    out of the agent-facing input schema, so callers cannot extend it.
    """

    session: CodeSession
    name: str = "python_code"
    description: str | None = None
    timeout: float = TOOL_TIMEOUT_SECONDS
    include_events: bool = False

    def __post_init__(self) -> None:
        if self.description is None:
            self.description = "Execute Python in a persistent session with approved tools, artifacts, workflows, and dependencies."
        self.timeout = _validated_timeout(self.timeout)

    @property
    def input_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python code to execute."},
            },
            "required": ["code"],
            "additionalProperties": False,
        }

    @property
    def instructions(self) -> str:
        """Markdown guide describing Marionette's namespaces for this tool."""
        return agent_instructions(tool_name=self.name)

    async def __call__(self, *, code: str) -> dict[str, Any]:
        return await self.call(code=code)

    async def call(self, *, code: str) -> dict[str, Any]:
        return serialize_run_result(
            await self.session.run(code, timeout=self.timeout), include_events=self.include_events
        )


@dataclass(slots=True)
class ResetSessionTool:
    """A framework adapter exposing explicit interpreter replacement for an AgentSession."""

    agent_session: AgentSession
    name: str = "reset_session"
    description: str = (
        "Close the current Python interpreter and start a fresh session, including after a timeout. "
        "Session variables and imports are discarded; persisted artifacts and workflows remain."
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
        runtime_or_client: Any,
        *,
        executor: Any | None = None,
        timeout: float = TOOL_TIMEOUT_SECONDS,
        sync_deps: bool = True,
        include_events: bool = False,
        tool_name: str = "python_code",
        tool_description: str | None = None,
        reset_tool_name: str = "reset_session",
        context: Mapping[str, Any] | None = None,
    ) -> None:
        from marionette.boundary import validate_session_context
        from marionette.client import RuntimeClient

        self.timeout = _validated_timeout(timeout)
        self.context = validate_session_context(context)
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
        self.runtime = runtime_or_client
        self.executor = executor
        self.sync_deps = sync_deps
        self.include_events = include_events
        self._tool_name = tool_name
        self._tool_description = tool_description
        self._reset_tool_name = reset_tool_name
        self._lock = asyncio.Lock()
        self._session: Any = None
        self._execution_tool = CodeExecutionTool(
            self,
            name=tool_name,
            description=tool_description,
            timeout=self.timeout,
            include_events=include_events,
        )
        self._reset_tool = ResetSessionTool(self, name=reset_tool_name)

    @property
    def session(self) -> Any:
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
    def instructions(self) -> str:
        return agent_instructions(tool_name=self._tool_name, reset_tool_name=self._reset_tool_name)

    def as_tools(self) -> tuple[CodeExecutionTool, ResetSessionTool]:
        return (self._execution_tool, self._reset_tool)

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> Self:
        async with self._lock:
            if self._session is None:
                await self._open_unlocked()
        return self

    async def reset(self) -> None:
        """Close the active session (if any) and start a fresh interpreter."""
        async with self._lock:
            await self._close_unlocked()
            await self._open_unlocked()

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        async with self._lock:
            if self._session is None:
                raise RuntimeError(
                    "No interpreter is available; start or reset the AgentSession first"
                )
            budget = self.timeout if timeout is None else _validated_timeout(timeout)
            return await self._session.run(code, timeout=budget)

    async def call_tools(self, method: str, **arguments: Any) -> Any:
        async with self._lock:
            if self._session is None:
                raise RuntimeError(
                    "No interpreter is available; start or reset the AgentSession first"
                )
            return await getattr(self._session.tools, method)(**arguments)

    async def close(self) -> None:
        async with self._lock:
            await self._close_unlocked()

    async def _open_unlocked(self) -> None:
        from marionette.client import RuntimeClient

        session = (
            self.runtime.session(context=self.context or None)
            if isinstance(self.runtime, RuntimeClient)
            else self.runtime.session(
                executor=self.executor,
                sync_deps=self.sync_deps,
                context=self.context or None,
            )
        )
        await session.start()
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
