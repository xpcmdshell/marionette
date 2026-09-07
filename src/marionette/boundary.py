from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any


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
