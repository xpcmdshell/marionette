from __future__ import annotations

import asyncio
import contextlib
import math
from collections import deque
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Self

from marionette.boundary import validate_session_context
from marionette.executors._process import _finish_cleanup

if TYPE_CHECKING:
    from marionette.executors.base import Executor
    from marionette.runtime import Runtime
    from marionette.session import Session


@dataclass(slots=True)
class _WarmEntry:
    session: Session
    created_at: float


class SessionPool:
    """Maintain pristine, never-executed warm sessions for low-latency acquisition.

    Sessions are never returned to the pool after use: each claimed session is
    bound to the caller's optional ``context`` before first execution and
    destroyed when released, while the pool refills asynchronously.
    """

    def __init__(
        self,
        runtime: Runtime,
        *,
        executor_factory: Callable[[], Executor],
        min_warm: int = 1,
        max_warm: int | None = None,
        idle_ttl: float | None = None,
        timeout: float | None = None,
        sync_deps: bool = True,
    ) -> None:
        if isinstance(min_warm, bool) or min_warm < 0:
            raise ValueError("min_warm must be a non-negative integer")
        resolved_max = max(1, min_warm) if max_warm is None else max_warm
        if isinstance(resolved_max, bool) or resolved_max < max(1, min_warm):
            raise ValueError("max_warm must be an integer >= max(1, min_warm)")
        if idle_ttl is not None and (
            isinstance(idle_ttl, bool)
            or not isinstance(idle_ttl, (int, float))
            or not math.isfinite(float(idle_ttl))
            or float(idle_ttl) <= 0
        ):
            raise ValueError("idle_ttl must be a finite positive number of seconds or None")

        self.runtime = runtime
        self.executor_factory = executor_factory
        self.min_warm = min_warm
        self.max_warm = resolved_max
        self.idle_ttl = None if idle_ttl is None else float(idle_ttl)
        self.timeout = timeout
        self.sync_deps = sync_deps
        self._warm: deque[_WarmEntry] = deque()
        self._lock = asyncio.Lock()
        self._start_lock = asyncio.Lock()
        self._startup_tasks: set[asyncio.Task[Session]] = set()
        self._refill_tasks: set[asyncio.Task[None]] = set()
        self._state = "new"
        self._close_task: asyncio.Task[None] | None = None

    @property
    def is_running(self) -> bool:
        return self._state == "open"

    @property
    def warm_count(self) -> int:
        return len(self._warm)

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> Self:
        async with self._start_lock:
            async with self._lock:
                if self.is_running:
                    return self
                if self._state != "new":
                    raise RuntimeError("A closed SessionPool cannot be reopened")
                self.runtime._require_open()
                self._state = "starting"

            created: list[Session] = []
            errors: list[BaseException] = []
            tasks: list[asyncio.Task[Session]] = []
            try:
                tasks = [asyncio.create_task(self._create_pristine()) for _ in range(self.min_warm)]
                async with self._lock:
                    self._startup_tasks.update(tasks)
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for item in results:
                        if isinstance(item, BaseException):
                            errors.append(item)
                        else:
                            created.append(item)
                if errors:
                    raise (
                        errors[0]
                        if len(errors) == 1
                        else BaseExceptionGroup("Failed to pre-warm SessionPool", errors)
                    )
                now = asyncio.get_running_loop().time()
                overflow: list[Session] = []
                async with self._lock:
                    if self._state != "starting":
                        overflow = created
                        created = []
                        raise RuntimeError("SessionPool was closed during startup")
                    for session in created:
                        if len(self._warm) < self.max_warm:
                            self._warm.append(_WarmEntry(session=session, created_at=now))
                        else:
                            overflow.append(session)
                    created = []
                    self._state = "open"
                if overflow:
                    await _finish_cleanup(
                        asyncio.create_task(self._close_sessions_strict(overflow))
                    )
                return self
            except BaseException:
                # Cancel any in-flight pre-warm tasks and settle + close every session created.
                for task in tasks:
                    if not task.done():
                        task.cancel()
                if tasks:
                    settled = await asyncio.gather(*tasks, return_exceptions=True)
                    for item in settled:
                        if not isinstance(item, BaseException) and item not in created:
                            created.append(item)
                async with self._lock:
                    if self._state == "starting":
                        self._state = "closed"
                if created:
                    await _finish_cleanup(
                        asyncio.create_task(self._close_sessions_best_effort(created))
                    )
                raise
            finally:
                async with self._lock:
                    for task in tasks:
                        self._startup_tasks.discard(task)

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        async with self._lock:
            self._state = "closing"
            startup = tuple(self._startup_tasks)
            refills = tuple(self._refill_tasks)
            entries = list(self._warm)
            self._warm.clear()
        for task in (*startup, *refills):
            task.cancel()
        if startup:
            settled_startup = await asyncio.gather(*startup, return_exceptions=True)
            for item in settled_startup:
                if not isinstance(item, BaseException):
                    entries.append(_WarmEntry(session=item, created_at=0.0))
        if refills:
            await asyncio.gather(*refills, return_exceptions=True)
        # Drain any sessions placed in _warm right as a refill settled.
        async with self._lock:
            entries.extend(self._warm)
            self._warm.clear()
            self._state = "closed"
        await self._close_sessions_strict([entry.session for entry in entries])

    @staticmethod
    async def _close_sessions_best_effort(sessions: list[Session]) -> None:
        if sessions:
            await asyncio.gather(*(session.close() for session in sessions), return_exceptions=True)

    @staticmethod
    async def _close_sessions_strict(sessions: list[Session]) -> None:
        if not sessions:
            return
        results = await asyncio.gather(
            *(session.close() for session in sessions), return_exceptions=True
        )
        errors = [item for item in results if isinstance(item, BaseException)]
        if errors:
            raise BaseExceptionGroup("Failed to close warm sessions in SessionPool", errors)

    @asynccontextmanager
    async def acquire(
        self,
        *,
        context: Mapping[str, Any] | None = None,
        timeout: float | None = None,
    ) -> AsyncGenerator[Session]:
        """Claim a pristine session, bind optional context, and destroy it on exit."""
        from marionette.session import _timeout

        if not self.is_running:
            raise RuntimeError("SessionPool is not open; enter or start the pool first")
        validated_timeout = _timeout(timeout)
        validated_context = validate_session_context(context) if context is not None else None
        session = await self._claim(context=validated_context, timeout=validated_timeout)
        try:
            yield session
        finally:
            await session.close()

    async def _claim(self, *, context: Mapping[str, Any] | None, timeout: float | None) -> Session:
        stale: list[Session] = []
        claimed: Session | None = None
        popped_any = False
        now = asyncio.get_running_loop().time()
        async with self._lock:
            while self._warm:
                entry = self._warm.popleft()
                popped_any = True
                expired = self.idle_ttl is not None and (now - entry.created_at) >= self.idle_ttl
                if expired or not entry.session.is_running:
                    stale.append(entry.session)
                    continue
                claimed = entry.session
                break
        if popped_any:
            self._schedule_refill()

        try:
            if stale:
                await self._close_sessions_strict(stale)
            if claimed is None:
                return await self._create_pristine(context=context, timeout=timeout)
            if timeout is not None:
                claimed.timeout = timeout
            if context is not None:
                await claimed.bind_context(context)
            return claimed
        except BaseException:
            if claimed is not None:
                await _finish_cleanup(asyncio.create_task(claimed.close()))
            raise

    async def _create_pristine(
        self,
        *,
        context: Mapping[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Session:
        session = self.runtime.session(
            executor=self.executor_factory(),
            timeout=self.timeout if timeout is None else timeout,
            sync_deps=self.sync_deps,
            context=context,
        )
        try:
            await session.start()
        except BaseException:
            await _finish_cleanup(asyncio.create_task(session.close()))
            raise
        return session

    def _schedule_refill(self) -> None:
        if not self.is_running or self.min_warm == 0:
            return
        needed = self.min_warm - (len(self._warm) + len(self._refill_tasks))
        for _ in range(max(0, needed)):
            task = asyncio.create_task(self._refill_one())
            self._refill_tasks.add(task)
            task.add_done_callback(self._refill_tasks.discard)

    async def _refill_one(self) -> None:
        session: Session | None = None
        try:
            if not self.is_running:
                return
            session = await self._create_pristine()
            now = asyncio.get_running_loop().time()
            async with self._lock:
                if self.is_running and len(self._warm) < self.max_warm:
                    self._warm.append(_WarmEntry(session=session, created_at=now))
                    session = None
        except asyncio.CancelledError:
            raise
        except Exception:
            # Background refill failures are non-fatal; acquire() falls back to direct creation.
            pass
        finally:
            if session is not None:
                with contextlib.suppress(Exception):
                    await session.close()
