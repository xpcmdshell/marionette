from __future__ import annotations

from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Self

from marionette.results import ErrorInfo, RunEvent, RunResult


DEFAULT_CODE_TOOL_INPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "code": {"type": "string", "description": "Python code to execute in the Marionette runtime."},
        "timeout": {
            "type": "number",
            "description": "Optional execution timeout in seconds. Defaults to the tool timeout.",
        },
    },
    "required": ["code"],
    "additionalProperties": False,
}


@dataclass(slots=True)
class CodeExecutionTool:
    """Framework-neutral async tool wrapper around a Marionette runtime."""

    runtime: Any
    name: str = "python_code"
    description: str = (
        "Execute Python code in a Marionette runtime. Code can use the runtime's mediated tools, "
        "artifacts, workflows, and dependencies."
    )
    timeout: float | None = None
    _opened_runtime: bool = field(default=False, init=False)

    @property
    def input_schema(self) -> dict[str, Any]:
        return {
            **DEFAULT_CODE_TOOL_INPUT_SCHEMA,
            "properties": {
                key: dict(value) for key, value in DEFAULT_CODE_TOOL_INPUT_SCHEMA["properties"].items()
            },
            "required": list(DEFAULT_CODE_TOOL_INPUT_SCHEMA["required"]),
        }

    async def __aenter__(self) -> Self:
        self._opened_runtime = not self.runtime.is_running
        if self._opened_runtime:
            await self.runtime.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._opened_runtime:
            self._opened_runtime = False
            await self.runtime.__aexit__(exc_type, exc, traceback)

    async def __call__(self, *, code: str, timeout: float | None = None) -> dict[str, Any]:
        return await self.call(code=code, timeout=timeout)

    async def call(self, *, code: str, timeout: float | None = None) -> dict[str, Any]:
        result = await self.runtime.run(code, timeout=self.timeout if timeout is None else timeout)
        return serialize_run_result(result)


def create_code_execution_tool(
    runtime: Any,
    *,
    name: str = "python_code",
    description: str | None = None,
    timeout: float | None = None,
) -> CodeExecutionTool:
    kwargs: dict[str, Any] = {"runtime": runtime, "name": name, "timeout": timeout}
    if description is not None:
        kwargs["description"] = description
    return CodeExecutionTool(**kwargs)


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
    if error is None:
        return None
    return {"kind": error.kind, "message": error.message, "traceback": error.traceback}


def serialize_event(event: RunEvent) -> dict[str, Any]:
    return {"kind": event.kind, "data": dict(event.data)}
