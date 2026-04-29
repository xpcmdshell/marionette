from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class RunEvent:
    kind: str
    data: dict[str, Any] = field(default_factory=dict)
    timestamp: str = field(default_factory=lambda: datetime.now(UTC).isoformat())


@dataclass(frozen=True, slots=True)
class ErrorInfo:
    kind: str
    message: str
    traceback: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "message": self.message, "traceback": self.traceback}


@dataclass(frozen=True, slots=True)
class RunResult:
    status: str
    value: Any = None
    stdout: str = ""
    stderr: str = ""
    error: ErrorInfo | None = None
    events: Sequence[RunEvent] = ()

    def completed_event(self) -> RunEvent:
        return RunEvent(
            kind="run.completed",
            data={
                "status": self.status,
                "value": self.value,
                "stdout": self.stdout,
                "stderr": self.stderr,
                "error": None if self.error is None else self.error.to_dict(),
            },
        )


def collect_events(events: Sequence[RunEvent]) -> RunResult:
    stdout = "".join(str(event.data.get("text", "")) for event in events if event.kind == "stdout")
    stderr = "".join(str(event.data.get("text", "")) for event in events if event.kind == "stderr")
    completed = next((event for event in reversed(events) if event.kind == "run.completed"), None)
    if completed is None:
        return RunResult(status="error", stdout=stdout, stderr=stderr, error=ErrorInfo("protocol", "Run never completed"), events=events)
    error_data = completed.data.get("error")
    error = None if error_data is None else ErrorInfo(**dict(error_data))
    return RunResult(
        status=str(completed.data.get("status") or "error"),
        value=completed.data.get("value"),
        stdout=str(completed.data.get("stdout") or stdout),
        stderr=str(completed.data.get("stderr") or stderr),
        error=error,
        events=tuple(events),
    )
