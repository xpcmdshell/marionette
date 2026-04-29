"""
Core result and record types.  All public; nothing here is implementation.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from marionette._artifacts import ArtifactStore


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class MarionetteError(Exception):
    """Base for all library errors."""


class ExecutionError(MarionetteError):
    """Raised when the interpreter encounters an unhandled exception."""

    def __init__(
        self,
        message: str,
        *,
        exc_type: str | None = None,
        traceback: str | None = None,
    ) -> None:
        super().__init__(message)
        self.exc_type = exc_type
        self.traceback = traceback

    def __str__(self) -> str:
        if self.traceback:
            return self.traceback
        return super().__str__()


class ToolError(MarionetteError):
    """Raised when a tool call fails."""

    def __init__(self, message: str, *, tool_name: str | None = None) -> None:
        super().__init__(message)
        self.tool_name = tool_name


class SandboxViolation(MarionetteError):
    """Raised when code violates the active sandbox policy."""

    def __init__(self, message: str, *, policy: str | None = None) -> None:
        super().__init__(message)
        self.policy = policy


class DependencyError(MarionetteError):
    """Raised when package installation fails."""


class MiddlewareDenied(MarionetteError):
    """Raised when middleware denies a request."""

    def __init__(self, message: str = "Denied by policy", *, rule: str | None = None) -> None:
        super().__init__(message)
        self.rule = rule


# ---------------------------------------------------------------------------
# Artifact  (lazy – data fetched on first access from the store)
# ---------------------------------------------------------------------------


@dataclass
class Artifact:
    """A file-like object produced by an execution or tool call."""

    id: str
    name: str
    mime_type: str
    size: int
    uri: str | None = None
    _store: "ArtifactStore | None" = field(default=None, repr=False, compare=False)
    _data: bytes | None = field(default=None, repr=False, compare=False)

    def read(self) -> bytes:
        """Return raw bytes; fetched from the store on first call."""
        if self._data is None:
            if self._store is None:
                raise MarionetteError("Artifact has no backing store")
            self._data = self._store.fetch(self.id)
        return self._data

    def read_text(self, encoding: str = "utf-8") -> str:
        return self.read().decode(encoding)

    def save(self, path: Path | str) -> None:
        Path(path).write_bytes(self.read())

    def __repr__(self) -> str:
        return f"<Artifact id={self.id!r} name={self.name!r} mime={self.mime_type!r} size={self.size}>"


# ---------------------------------------------------------------------------
# Execution result
# ---------------------------------------------------------------------------


@dataclass
class ExecutionResult:
    """
    Everything produced by a single ``Session.run()`` call.

    Attributes:
        stdout:    Captured standard output.
        stderr:    Captured standard error.
        result:    Value of the last expression, or ``None`` for statements.
        artifacts: Files written during execution (plots, CSVs, …).
        error:     ``ExecutionError`` if the code raised; otherwise ``None``.
        duration:  Wall-clock seconds from submission to completion.
        variables: Snapshot of top-level names added/mutated by this cell.
    """

    stdout: str
    stderr: str
    result: Any
    artifacts: list[Artifact]
    error: ExecutionError | None
    duration: float
    variables: dict[str, Any] = field(default_factory=dict)

    # Convenience ----------------------------------------------------------------

    def raise_for_error(self) -> "ExecutionResult":
        """Re-raise ``self.error`` if present; otherwise return ``self``."""
        if self.error is not None:
            raise self.error
        return self

    @property
    def ok(self) -> bool:
        return self.error is None

    def __repr__(self) -> str:  # pragma: no cover
        status = "ok" if self.ok else f"error={self.error!r}"
        return f"<ExecutionResult {status} stdout={self.stdout[:40]!r}>"


# ---------------------------------------------------------------------------
# Tool result
# ---------------------------------------------------------------------------


@dataclass
class ToolResult:
    """
    Everything produced by a single ``Session.call_tool()`` call.

    Attributes:
        name:      The tool that was invoked.
        output:    Structured return value from the tool.
        artifacts: Any file artifacts the tool produced.
        error:     ``ToolError`` if the call failed; otherwise ``None``.
        duration:  Wall-clock seconds.
    """

    name: str
    output: Any
    artifacts: list[Artifact]
    error: ToolError | None
    duration: float

    def raise_for_error(self) -> "ToolResult":
        if self.error is not None:
            raise self.error
        return self

    @property
    def ok(self) -> bool:
        return self.error is None


# ---------------------------------------------------------------------------
# History / checkpointing
# ---------------------------------------------------------------------------


@dataclass
class ExecutionRecord:
    """Immutable log entry for a single cell execution."""

    cell_index: int
    code: str
    result: ExecutionResult
    session_id: str


@dataclass
class ToolRecord:
    """Immutable log entry for a single tool call."""

    call_index: int
    name: str
    kwargs: dict[str, Any]
    result: ToolResult
    session_id: str


@dataclass
class SessionCheckpoint:
    """
    Opaque snapshot of session state.  Pass to ``Session.restore()``
    to wind back to a known-good point without restarting the executor.
    """

    session_id: str
    cell_index: int
    _state: bytes = field(repr=False)  # serialized interpreter namespace
