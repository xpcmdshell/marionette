from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Protocol

from marionette.results import ErrorInfo, RunEvent, RunResult

TOOL_TIMEOUT_SECONDS: float = 60.0
"""Default host-side deadline for every CodeExecutionTool run; agents cannot change it."""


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

    async def __call__(self, *, code: str) -> dict[str, Any]:
        return await self.call(code=code)

    async def call(self, *, code: str) -> dict[str, Any]:
        return serialize_run_result(
            await self.session.run(code, timeout=self.timeout), include_events=self.include_events
        )


def serialize_run_result(result: RunResult, *, include_events: bool = False) -> dict[str, Any]:
    """Compact payload by default; the event log is diagnostic and opt-in."""
    payload: dict[str, Any] = {
        "status": result.status,
        "value": result.value,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "error": serialize_error(result.error),
    }
    if include_events:
        payload["events"] = [serialize_event(event) for event in result.events]
    return payload


def serialize_error(error: ErrorInfo | None) -> dict[str, Any] | None:
    return None if error is None else error.to_dict()


def serialize_event(event: RunEvent) -> dict[str, Any]:
    return {"kind": event.kind, "data": event.data, "timestamp": event.timestamp}
