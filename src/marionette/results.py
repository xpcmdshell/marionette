from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Self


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
    pending_approval: dict[str, Any] | None = None

    def completed_event(self) -> RunEvent:
        data: dict[str, Any] = {
            "status": self.status,
            "value": self.value,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "error": None if self.error is None else self.error.to_dict(),
        }
        if self.pending_approval is not None:
            data["pending_approval"] = dict(self.pending_approval)
        return RunEvent(kind="run.completed", data=data)

    def raise_for_status(self) -> Self:
        """Return self when the run succeeded; raise RunError carrying this result otherwise."""
        if self.status != "ok":
            raise RunError(self)
        return self


class RunError(RuntimeError):
    """A run ended with a non-ok status (error, timeout, interrupted).

    Keeps the full RunResult reachable so callers can still inspect the value,
    output streams, and events after a failure; str(exc) renders the structured
    error kind, message, and traceback for logs.
    """

    def __init__(self, result: RunResult) -> None:
        self.result = result
        super().__init__(_failure_message(result))

    @property
    def kind(self) -> str | None:
        return None if self.result.error is None else self.result.error.kind

    @property
    def message(self) -> str | None:
        return None if self.result.error is None else self.result.error.message

    @property
    def traceback(self) -> str | None:
        return None if self.result.error is None else self.result.error.traceback


def _failure_message(result: RunResult) -> str:
    lines = [f"Run finished with status {result.status!r}"]
    if result.error is not None:
        lines.append(f"{result.error.kind}: {result.error.message}")
        if result.error.traceback:
            lines.append(result.error.traceback.rstrip())
    elif result.stderr:
        lines.append(f"stderr: {result.stderr.rstrip()}")
    return "\n".join(lines)


def collect_events(events: Sequence[RunEvent]) -> RunResult:
    stdout = "".join(str(event.data.get("text", "")) for event in events if event.kind == "stdout")
    stderr = "".join(str(event.data.get("text", "")) for event in events if event.kind == "stderr")
    completed = next((event for event in reversed(events) if event.kind == "run.completed"), None)
    if completed is None:
        return RunResult(
            status="error",
            stdout=stdout,
            stderr=stderr,
            error=ErrorInfo("protocol", "Run never completed"),
            events=events,
        )
    error_data = completed.data.get("error")
    error = None if error_data is None else ErrorInfo(**dict(error_data))
    pending = completed.data.get("pending_approval")
    return RunResult(
        status=str(completed.data.get("status") or "error"),
        value=completed.data.get("value"),
        stdout=str(completed.data.get("stdout") or stdout),
        stderr=str(completed.data.get("stderr") or stderr),
        error=error,
        events=tuple(events),
        pending_approval=dict(pending) if isinstance(pending, dict) else None,
    )


class RunStream:
    """Async iterator of RunEvents that collects the completed RunResult as it streams."""

    def __init__(self, events: AsyncIterator[RunEvent]) -> None:
        self._events_iter = events
        self._collected: list[RunEvent] = []
        self._result: RunResult | None = None

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> RunEvent:
        try:
            event = await self._events_iter.__anext__()
        except StopAsyncIteration:
            if self._result is None:
                self._result = collect_events(self._collected)
            raise
        self._collected.append(event)
        if event.kind == "run.completed":
            self._result = collect_events(self._collected)
        return event

    async def aclose(self) -> None:
        aclose = getattr(self._events_iter, "aclose", None)
        if aclose is not None:
            await aclose()

    @property
    def events(self) -> tuple[RunEvent, ...]:
        return tuple(self._collected)

    @property
    def result(self) -> RunResult:
        if self._result is None:
            raise RuntimeError(
                "RunStream.result is unavailable before the stream finishes; "
                "iterate the stream to completion first"
            )
        return self._result
