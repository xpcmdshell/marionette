"""
Middleware – composable pre/post-processing for execution and tool requests.

Design
------
Each stage wraps the next in a classic ASGI/WSGI-style chain.  The fluent
builder avoids boilerplate while keeping per-stage config close to the stage
declaration.

Stages are applied in declaration order.  ``deny`` runs before ``log`` if
declared first; swap the calls to reverse that.

Usage::

    chain = (
        MiddlewareChain()
        .log(level="INFO")
        .deny(when=lambda r: "os.system" in r.code)
        .rewrite(transform=strip_comments)
        .cache(ttl=300)
        .retry(max_attempts=3, on=TimeoutError)
    )

The chain is attached to a ``Runtime`` and is shared across all sessions
spawned by that runtime.  Session-level overrides are supported by passing
``middleware=`` to ``runtime.session()``.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Awaitable, TYPE_CHECKING

if TYPE_CHECKING:
    from marionette._types import ExecutionResult, ToolResult

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Request envelopes  (what middleware stages see)
# ---------------------------------------------------------------------------


@dataclass
class ExecutionRequest:
    """Envelope wrapping a ``session.run()`` call before it reaches the executor."""

    code: str
    session_id: str
    timeout: float | None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class ToolRequest:
    """Envelope wrapping a ``session.call_tool()`` call before it reaches the registry."""

    name: str
    kwargs: dict[str, Any]
    session_id: str
    metadata: dict[str, Any] = field(default_factory=dict)


Request = ExecutionRequest | ToolRequest


# ---------------------------------------------------------------------------
# Stage descriptors  (pure config; execution happens inside the runtime)
# ---------------------------------------------------------------------------


@dataclass
class _DenyStage:
    when: Callable[[Request], bool]
    message: str
    rule: str | None


@dataclass
class _LogStage:
    level: str
    sink: Callable[[logging.LogRecord], None] | None


@dataclass
class _ApproveStage:
    handler: Callable[[Request], Awaitable[bool]]
    timeout: float


@dataclass
class _RewriteStage:
    transform: Callable[[Request], Request]


@dataclass
class _InjectStage:
    before: str | None
    after: str | None
    variables: dict[str, Any] | None


@dataclass
class _CacheStage:
    store: "CacheStore | None"
    ttl: float | None
    key: Callable[[Request], str] | None


@dataclass
class _RetryStage:
    max_attempts: int
    backoff: float
    on: tuple[type[Exception], ...]


Stage = (
    _DenyStage
    | _LogStage
    | _ApproveStage
    | _RewriteStage
    | _InjectStage
    | _CacheStage
    | _RetryStage
)


# ---------------------------------------------------------------------------
# Cache store protocol
# ---------------------------------------------------------------------------


class CacheStore:
    """
    Pluggable cache backend.  Override ``get`` / ``set`` for custom stores.

    The default in-process ``MemoryCacheStore`` is a simple LRU dict.
    Production deployments typically swap in a Redis-backed store.
    """

    def get(self, key: str) -> "ExecutionResult | ToolResult | None":
        raise NotImplementedError

    def set(self, key: str, value: "ExecutionResult | ToolResult", ttl: float | None) -> None:
        raise NotImplementedError


class MemoryCacheStore(CacheStore):
    """Simple in-process LRU cache (no eviction policy beyond maxsize)."""

    def __init__(self, maxsize: int = 256) -> None:
        from collections import OrderedDict
        self._cache: OrderedDict[str, tuple["ExecutionResult | ToolResult", float | None, float]] = (
            OrderedDict()
        )
        self._maxsize = maxsize

    def get(self, key: str) -> "ExecutionResult | ToolResult | None":
        if key not in self._cache:
            return None
        value, ttl, stored_at = self._cache[key]
        if ttl is not None and time.monotonic() - stored_at > ttl:
            del self._cache[key]
            return None
        self._cache.move_to_end(key)
        return value

    def set(self, key: str, value: "ExecutionResult | ToolResult", ttl: float | None) -> None:
        self._cache[key] = (value, ttl, time.monotonic())
        self._cache.move_to_end(key)
        if len(self._cache) > self._maxsize:
            self._cache.popitem(last=False)


# ---------------------------------------------------------------------------
# MiddlewareChain  – fluent builder
# ---------------------------------------------------------------------------


class MiddlewareChain:
    """
    Ordered pipeline of middleware stages applied to every execution/tool
    request flowing through the runtime.

    All methods return ``self`` for chaining.  The chain is immutable after
    it is attached to a ``Runtime``; call ``.copy()`` to branch.

    Example::

        chain = (
            MiddlewareChain()
            .log()
            .deny(when=lambda r: isinstance(r, ExecutionRequest) and "eval(" in r.code)
            .approve(handler=human_review_queue)
            .cache(ttl=60)
            .retry(max_attempts=2, on=TimeoutError)
        )
    """

    def __init__(self) -> None:
        self._stages: list[Stage] = []

    # ------------------------------------------------------------------
    # Stage builders
    # ------------------------------------------------------------------

    def deny(
        self,
        *,
        when: Callable[[Request], bool],
        message: str = "Denied by policy",
        rule: str | None = None,
    ) -> "MiddlewareChain":
        """
        Raise ``MiddlewareDenied`` when ``when(request)`` returns ``True``.

        Parameters
        ----------
        when:
            Predicate.  Receives the full request envelope.
        message:
            Human-readable denial message.
        rule:
            Optional machine-readable rule identifier for structured logging.
        """
        self._stages.append(_DenyStage(when=when, message=message, rule=rule))
        return self

    def log(
        self,
        *,
        level: str = "INFO",
        sink: Callable[[logging.LogRecord], None] | None = None,
    ) -> "MiddlewareChain":
        """
        Emit a structured log record for each request and its result.

        Parameters
        ----------
        level:
            Python logging level name (``"DEBUG"``, ``"INFO"``, …).
        sink:
            Optional custom handler function.  When ``None``, the library's
            ``marionette.middleware`` logger is used.
        """
        self._stages.append(_LogStage(level=level, sink=sink))
        return self

    def approve(
        self,
        *,
        handler: Callable[[Request], Awaitable[bool]],
        timeout: float = 30.0,
    ) -> "MiddlewareChain":
        """
        Pause execution pending human or system approval.

        The ``handler`` is an async callable that returns ``True`` to allow
        or ``False`` / raises to deny.  Use this for human-in-the-loop
        workflows or compliance gates.

        Parameters
        ----------
        handler:
            Async function ``(request) -> bool``.
        timeout:
            Seconds to wait before auto-denying.
        """
        self._stages.append(_ApproveStage(handler=handler, timeout=timeout))
        return self

    def rewrite(
        self,
        *,
        transform: Callable[[Request], Request],
    ) -> "MiddlewareChain":
        """
        Mutate the request before it reaches later stages.

        Useful for stripping dangerous constructs, normalising code style,
        or injecting session-specific imports at a policy level.

        Parameters
        ----------
        transform:
            Pure function ``(request) -> request``.  Should return the same
            subtype it receives.
        """
        self._stages.append(_RewriteStage(transform=transform))
        return self

    def inject(
        self,
        *,
        before: str | None = None,
        after: str | None = None,
        variables: dict[str, Any] | None = None,
    ) -> "MiddlewareChain":
        """
        Prepend/append code snippets or inject variables into every execution.

        Useful for adding mandatory imports, setting up logging, or providing
        shared utilities without burdening callers.

        Parameters
        ----------
        before:
            Python source prepended to every ``ExecutionRequest.code``.
        after:
            Python source appended to every ``ExecutionRequest.code``.
        variables:
            Name→value pairs merged into the session namespace before execution.
        """
        self._stages.append(_InjectStage(before=before, after=after, variables=variables))
        return self

    def cache(
        self,
        *,
        store: CacheStore | None = None,
        ttl: float | None = None,
        key: Callable[[Request], str] | None = None,
    ) -> "MiddlewareChain":
        """
        Return a cached result for identical requests.

        The default key is ``sha256(session_id + serialised_request)``.
        Supply a custom ``key`` function to coarsen or broaden the cache
        scope (e.g. share results across sessions for pure functions).

        Parameters
        ----------
        store:
            Cache backend.  Defaults to an in-process ``MemoryCacheStore``.
        ttl:
            Cache entry TTL in seconds.  ``None`` → entries never expire.
        key:
            ``(request) -> str`` cache key function.
        """
        effective_store = store if store is not None else MemoryCacheStore()
        self._stages.append(_CacheStage(store=effective_store, ttl=ttl, key=key))
        return self

    def retry(
        self,
        *,
        max_attempts: int = 3,
        backoff: float = 1.0,
        on: type[Exception] | tuple[type[Exception], ...] = Exception,
    ) -> "MiddlewareChain":
        """
        Re-submit the request on transient failures.

        Parameters
        ----------
        max_attempts:
            Total number of attempts (including the first).
        backoff:
            Base sleep in seconds between attempts (exponential: attempt × backoff).
        on:
            Exception type(s) that trigger a retry.  Defaults to all exceptions.
        """
        exc_tuple = on if isinstance(on, tuple) else (on,)
        self._stages.append(_RetryStage(max_attempts=max_attempts, backoff=backoff, on=exc_tuple))
        return self

    # ------------------------------------------------------------------
    # Utility
    # ------------------------------------------------------------------

    def copy(self) -> "MiddlewareChain":
        """Return a shallow copy so callers can branch without aliasing."""
        new = MiddlewareChain()
        new._stages = list(self._stages)
        return new

    def __len__(self) -> int:
        return len(self._stages)

    def __repr__(self) -> str:
        names = [type(s).__name__.lstrip("_").replace("Stage", "") for s in self._stages]
        return f"MiddlewareChain([{', '.join(names)}])"
