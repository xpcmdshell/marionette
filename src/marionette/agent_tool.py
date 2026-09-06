from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from marionette.results import ErrorInfo, RunEvent, RunResult


class CodeSession(Protocol):
    async def run(self, code: str, *, timeout: float | None = None) -> RunResult: ...


@dataclass(slots=True)
class CodeExecutionTool:
    """A framework adapter borrowing an already-open session; it never owns resources."""

    session: CodeSession
    name: str = "python_code"
    description: str | None = None
    timeout: float | None = None

    def __post_init__(self) -> None:
        if self.description is None:
            self.description = "Execute Python in a persistent session with approved tools, artifacts, workflows, and dependencies."

    @property
    def input_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python code to execute."},
                "timeout": {"type": "number", "exclusiveMinimum": 0},
            },
            "required": ["code"],
            "additionalProperties": False,
        }

    async def __call__(self, *, code: str, timeout: float | None = None) -> dict[str, Any]:
        return await self.call(code=code, timeout=timeout)

    async def call(self, *, code: str, timeout: float | None = None) -> dict[str, Any]:
        return serialize_run_result(await self.session.run(code, timeout=self.timeout if timeout is None else timeout))


def serialize_run_result(result: RunResult) -> dict[str, Any]:
    return {
        "status": result.status,
        "value": result.value,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "error": serialize_error(result.error),
        "events": [serialize_event(event) for event in result.events],
    }


def serialize_error(error: ErrorInfo | None) -> dict[str, Any] | None:
    return None if error is None else error.to_dict()


def serialize_event(event: RunEvent) -> dict[str, Any]:
    return {"kind": event.kind, "data": event.data, "timestamp": event.timestamp}
