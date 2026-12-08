from __future__ import annotations

import copy
import json
from collections.abc import Awaitable, Callable, Generator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

_EMPTY_METADATA: Mapping[str, Any] = MappingProxyType({})

# Holds a pair of (pause, resume) callbacks for the active Session execution clock.
_execution_clock_controls: ContextVar[tuple[Callable[[], None], Callable[[], None]] | None] = (
    ContextVar("marionette_execution_clock_controls", default=None)
)


def validate_session_context(context: Mapping[str, Any] | None) -> Mapping[str, Any]:
    """Validate and freeze JSON-safe non-secret caller context metadata."""
    if context is None:
        return _EMPTY_METADATA
    if not isinstance(context, Mapping):
        raise TypeError("session context must be a mapping of string keys to JSON-safe values")
    normalized: dict[str, Any] = {}
    for key, value in context.items():
        if not isinstance(key, str):
            raise TypeError("session context keys must be strings")
        normalized[key] = copy.deepcopy(value)
    try:
        json.dumps(normalized)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "session context must contain only JSON-serializable metadata (do not pass live clients or credentials)"
        ) from exc
    return MappingProxyType(normalized)


@contextmanager
def pause_execution_timeout() -> Generator[None]:
    """Pause the active session's compute timeout clock while awaiting human approval."""
    controls = _execution_clock_controls.get()
    if controls is None:
        yield
        return
    pause, resume = controls
    pause()
    try:
        yield
    finally:
        resume()


@dataclass(frozen=True, slots=True)
class BoundaryRequest:
    target: str
    method: str
    arguments: dict[str, Any]
    request_id: str | None = None

    @property
    def name(self) -> str:
        return f"{self.target}.{self.method}"


@dataclass(frozen=True, slots=True)
class BoundaryContext:
    caller: str
    session_id: str
    execution_id: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_METADATA)


@dataclass(frozen=True, slots=True)
class BoundaryResult:
    value: Any


BoundaryNext = Callable[[BoundaryRequest, BoundaryContext], Awaitable[BoundaryResult]]
BoundaryMiddleware = Callable[
    [BoundaryRequest, BoundaryContext, BoundaryNext], Awaitable[BoundaryResult]
]


async def call_boundary(
    middleware: tuple[BoundaryMiddleware, ...],
    request: BoundaryRequest,
    context: BoundaryContext,
    call_next: BoundaryNext,
) -> BoundaryResult:
    async def invoke(
        index: int, current_request: BoundaryRequest, current_context: BoundaryContext
    ) -> BoundaryResult:
        if index == len(middleware):
            return await call_next(current_request, current_context)
        return await middleware[index](
            current_request,
            current_context,
            lambda next_request, next_context: invoke(index + 1, next_request, next_context),
        )

    return await invoke(0, request, context)
