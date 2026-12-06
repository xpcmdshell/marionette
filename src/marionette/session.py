from __future__ import annotations

import asyncio
import math
import weakref
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from marionette.boundary import BoundaryContext, BoundaryRequest, BoundaryResult, call_boundary
from marionette.executors._process import _finish_cleanup
from marionette.results import ErrorInfo, RunEvent, RunResult, collect_events
from marionette.services import Tools
from marionette.wire import EncodeError, decode_message, encode_message

if TYPE_CHECKING:
    from marionette.agent_tool import CodeExecutionTool
    from marionette.executors.base import Executor, WorkerConnection
    from marionette.runtime import Runtime

_session_work: ContextVar[
    tuple[tuple[weakref.ReferenceType[Session], weakref.ReferenceType[asyncio.Task[Any]]], ...]
] = ContextVar("marionette_session_work", default=())


def _check_shutdown_owner(owner: Session | Runtime) -> None:
    for session_ref, task_ref in _session_work.get():
        session, task = session_ref(), task_ref()
        if (
            session is not None
            and task is not None
            and not task.done()
            and (session is owner or session.runtime is owner)
        ):
            raise RuntimeError(
                "Session-owned work cannot synchronously shut down its own session or runtime; "
                "request shutdown from the lifecycle owner"
            )


class SessionBusyError(RuntimeError):
    pass


class SessionClosedError(RuntimeError):
    pass


def _timeout(value: float | None) -> float | None:
    if value is not None and (not math.isfinite(value) or value <= 0):
        raise ValueError("timeout must be a finite positive number or None")
    return value


class Session:
    """One interpreter. Forced termination retires it rather than hiding lost Python state."""

    def __init__(
        self,
        runtime: Runtime,
        *,
        executor: Executor,
        timeout: float | None = None,
        sync_deps: bool = True,
    ) -> None:
        runtime._validate_executor(executor)
        self.runtime = runtime
        self.executor = executor
        self.id = str(uuid4())
        self.timeout = _timeout(timeout)
        self._sync_deps = sync_deps
        self._state = "new"
        self._start_lock = asyncio.Lock()
        self._connection: WorkerConnection | None = None
        self._opening: asyncio.Task[WorkerConnection] | None = None
        self._reader: asyncio.Task[None] | None = None
        self._active: asyncio.Task[None] | None = None
        self._dispose_task: asyncio.Task[None] | None = None
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._host_tasks: set[asyncio.Task[None]] = set()
        self._sdk_tool_tasks: set[asyncio.Task[Any]] = set()
        self._host_sending: set[asyncio.Task[None]] = set()
        self._events: asyncio.Queue[RunEvent | None] | None = None
        self._execution_id: str | None = None
        self._stdout: list[str] = []
        self._stderr: list[str] = []
        self._tool_host = "runtime"
        self.tools = Tools(self._call_tools)

    @property
    def is_running(self) -> bool:
        return self._state == "open"

    async def __aenter__(self) -> Self:
        return await self.start()

    async def start(self) -> Self:
        """Start the interpreter and prepare its dependencies before returning.

        Starting an open session is idempotent. A closed session cannot be reopened.
        Use close() or an async context manager to release its worker.
        """
        async with self._start_lock:
            if self.is_running:
                return self
            if self._state != "new":
                raise SessionClosedError(
                    "A closed session cannot be reopened; create a new session"
                )
            async with self.runtime._lock:
                if self._state != "new":
                    raise SessionClosedError(
                        "A closed session cannot be reopened; create a new session"
                    )
                self.runtime._require_open()
                self._state = "starting"
                self.runtime._sessions.add(self)
            caller = asyncio.current_task()
            assert caller is not None
            cancellations = caller.cancelling()
            try:
                async with asyncio.timeout(_timeout(self.executor.startup_timeout)):
                    self._opening = asyncio.create_task(self._open())
                    connection = await asyncio.shield(self._opening)
                    if self._state != "starting":
                        raise SessionClosedError("Session was closed during startup")
                    self._connection = connection
                    self._opening = None
                    self._reader = asyncio.create_task(self._read_messages())
                    reply = await self._request(
                        {
                            "type": "init",
                            "session_id": self.id,
                            "manifest": {
                                "tools": self.runtime._tool_manifest
                                if self.executor.tool_host == "application"
                                else [],
                                "workflows": self.runtime._workflows.list(),
                            },
                        }
                    )
                    if reply.get("type") != "ready":
                        raise RuntimeError(f"Worker initialization failed: {reply!r}")
                    self._tool_host = reply.get("tool_host", "runtime")
                    if self._tool_host not in {"runtime", "executor"}:
                        raise RuntimeError("Worker returned an invalid tool host")
                    if (
                        self.executor.tool_host == "application" and self._tool_host != "runtime"
                    ) or (self.executor.tool_host == "executor" and self._tool_host != "executor"):
                        raise RuntimeError("Worker tool host does not match the executor")
                    if self._state != "starting":
                        raise SessionClosedError("Session was closed during initialization")
                    self._state = "open"
                    if self._sync_deps and self.runtime._deps.list():
                        result = await self.run(
                            "await deps.sync()", timeout=self.executor.startup_timeout
                        )
                        if result.status != "ok" or (
                            isinstance(result.value, dict) and result.value.get("failed")
                        ):
                            details = (
                                result.error.message if result.error is not None else result.value
                            )
                            raise RuntimeError(
                                f"Failed to prepare session dependencies: {details}. "
                                "Preinstall the configured packages or permit package downloads in the executor. "
                                "Use sync_deps=False only if you manage dependencies yourself."
                            )
                if not self.is_running:
                    raise SessionClosedError("Session was closed during dependency preparation")
            except BaseException as exc:
                # Disposal must already have been requested to classify this as
                # owner-driven closure. Retiring below also handles cancellation
                # originating inside the executor.
                closing = self._dispose_task is not None
                await self._retire()
                if (
                    closing
                    and isinstance(exc, asyncio.CancelledError)
                    and caller.cancelling() <= cancellations
                ):
                    raise SessionClosedError("Session was closed during startup") from None
                raise
        return self

    def _enter_work(self) -> None:
        # These operations run in dedicated tasks. Their context follows nested
        # tasks, so forwarding close() through create_task cannot hide a self-wait.
        # Copied contexts must not extend the lifetime of completed owners.
        task = asyncio.current_task()
        assert task is not None
        _session_work.set((*_session_work.get(), (weakref.ref(self), weakref.ref(task))))

    async def _open(self) -> WorkerConnection:
        self._enter_work()
        if self.executor.tool_host == "application":
            await self.runtime._prepare_local_tools()
        elif self.executor.tool_host == "executor":
            return await self.executor.open(tools=self.runtime._tool_config)
        return await self.executor.open()

    async def _call_tools(self, target: str, method: str, arguments: dict[str, Any]) -> Any:
        if not self.is_running:
            raise SessionClosedError("Session is not running; open a new session")
        caller = asyncio.current_task()
        assert caller is not None
        cancellations = caller.cancelling()
        local_task: asyncio.Task[Any] | None = None
        try:
            if self._tool_host == "runtime":
                local_task = asyncio.create_task(self._call_local_tools(method, arguments))
                self._sdk_tool_tasks.add(local_task)
                return await local_task
            reply = await self._request(
                {"type": "tools.request", "method": method, "arguments": arguments}
            )
            if reply.get("type") != "tools.result":
                raise RuntimeError(f"Unexpected tool host response: {reply!r}")
        except EncodeError:
            raise
        except asyncio.CancelledError:
            await self._retire()
            if caller.cancelling() <= cancellations:
                raise SessionClosedError("Session closed during the tool operation") from None
            raise
        except BaseException:
            if self._tool_host != "runtime":
                await self._retire()
            raise
        finally:
            if local_task is not None:
                self._sdk_tool_tasks.discard(local_task)
        if not reply.get("ok"):
            from marionette.client import RemoteRuntimeError

            error = dict(reply.get("error") or {})
            raise RemoteRuntimeError(
                str(error.get("message") or "Backend tool operation failed"),
                kind=str(error.get("kind") or "remote_error"),
            )
        return reply.get("value")

    async def _call_local_tools(self, method: str, arguments: dict[str, Any]) -> Any:
        self._enter_work()
        return await self.runtime._call_local_tools(
            method, arguments, session_id=self.id, caller="sdk"
        )

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        async with self.stream(code, timeout=timeout) as events:
            return collect_events([event async for event in events])

    @asynccontextmanager
    async def stream(
        self, code: str, *, timeout: float | None = None
    ) -> AsyncGenerator[AsyncIterator[RunEvent]]:
        if not self.is_running:
            raise SessionClosedError("Session is not running; open a new session")
        if self._active is not None:
            raise SessionBusyError("Session already has an active execution")
        deadline = _timeout(self.timeout if timeout is None else timeout)
        queue: asyncio.Queue[RunEvent | None] = asyncio.Queue()
        self._events = queue
        self._stdout = []
        self._stderr = []
        self._execution_id = str(uuid4())
        task = asyncio.create_task(self._execute(str(code), deadline, queue))
        self._active = task

        def completed(finished: asyncio.Task[None]) -> None:
            if finished.cancelled():
                queue.put_nowait(
                    RunResult(
                        status="interrupted",
                        error=ErrorInfo("interrupted", "Execution cancelled; session retired"),
                    ).completed_event()
                )
            queue.put_nowait(None)

        task.add_done_callback(completed)

        async def iterate() -> AsyncGenerator[RunEvent]:
            while (event := await queue.get()) is not None:
                yield event
            if not task.cancelled():
                await task

        events = iterate()
        try:
            yield events
        finally:
            await events.aclose()
            try:
                if not task.done():
                    await self.cancel()
                elif not task.cancelled():
                    await task
            finally:
                self._active = None
                self._events = None
                self._execution_id = None
                self._stdout = []
                self._stderr = []

    async def cancel(self) -> None:
        """Cancel active execution. Session-owned work must request this from its owner."""
        _check_shutdown_owner(self)
        task = self._active
        if task is None or task.done():
            return
        task.cancel()
        await self._retire()
        await asyncio.gather(task, return_exceptions=True)

    async def close(self) -> None:
        """Reclaim the worker. Session-owned work must request shutdown from its owner."""
        _check_shutdown_owner(self)
        task = self._active
        if task is not None and not task.done():
            task.cancel()
        await self._retire()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)

    async def _retire(self) -> None:
        if self._dispose_task is None:
            self._dispose_task = asyncio.create_task(self._dispose())
        await _finish_cleanup(self._dispose_task)

    async def _dispose(self) -> None:
        self._enter_work()
        self._state = "closed"
        connection, self._connection = self._connection, None
        opening, self._opening = self._opening, None
        if opening is not None:
            opening.cancel()
            try:
                # Acquisition may finish after cancellation was requested. The
                # result is still owned here even if start() never received it.
                connection = await opening
            except (asyncio.CancelledError, Exception):
                pass
        if self._reader is not None:
            self._reader.cancel()
        tasks = (*self._host_tasks, *self._sdk_tool_tasks)
        for task in tasks:
            task.cancel()
        try:
            if connection is not None:
                await connection.close()
        finally:
            await asyncio.gather(
                *tasks,
                *((self._reader,) if self._reader is not None else ()),
                return_exceptions=True,
            )
            for future in self._pending.values():
                if not future.done():
                    future.cancel()
            self.runtime._sessions.discard(self)
        if self._reader is not None and not self._reader.cancelled():
            # A reader-initiated cleanup failure must remain visible even when a
            # subsequent connection.close() is idempotent and returns normally.
            error = self._reader.exception()
            if error is not None:
                raise error

    async def _execute(
        self, code: str, timeout: float | None, queue: asyncio.Queue[RunEvent | None]
    ) -> None:
        self._enter_work()
        executed = False
        finished = False
        request = BoundaryRequest(
            "code", "run", {"code": code, "timeout": timeout}, request_id=self._execution_id
        )
        context = BoundaryContext(caller="interpreter", session_id=self.id)
        queue.put_nowait(RunEvent("run.started", {"code": code, "timeout": timeout}))

        async def execute(next_request: BoundaryRequest, _: BoundaryContext) -> BoundaryResult:
            nonlocal executed, finished
            if executed:
                raise RuntimeError("Execution middleware may invoke an execution only once")
            executed = True
            async with asyncio.timeout(_timeout(next_request.arguments.get("timeout"))):
                response = await self._request(
                    {
                        "type": "exec",
                        "id": self._execution_id,
                        "code": str(next_request.arguments["code"]),
                    }
                )
                if response.get("type") != "exec.result":
                    raise RuntimeError(f"Unexpected worker response: {response!r}")
                # Cancel unfinished tool work, but let started replies finish before
                # reusing the stream. Keep this drain inside the execution deadline
                # so a peer that stops reading cannot hold the session indefinitely.
                tasks = tuple(self._host_tasks)
                for task in tasks:
                    if task not in self._host_sending:
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if not self.is_running:
                    raise EOFError("Worker connection failed while finishing host replies")
            finished = True
            error = response.get("error")
            return BoundaryResult(
                RunResult(
                    status=str(response.get("status") or ("error" if error else "ok")),
                    value=response.get("value"),
                    stdout="".join(self._stdout),
                    stderr="".join(self._stderr),
                    error=ErrorInfo(**error) if error else None,
                )
            )

        try:
            result = (await call_boundary(self.runtime.middleware, request, context, execute)).value
            if not isinstance(result, RunResult):
                raise TypeError("Execution middleware must return a RunResult")
        except asyncio.CancelledError:
            await self._retire()
            result = RunResult(
                status="interrupted",
                error=ErrorInfo("interrupted", "Execution cancelled; session retired"),
            )
        except TimeoutError:
            await self._retire()
            result = RunResult(
                status="timeout", error=ErrorInfo("timeout", "Execution timed out; session retired")
            )
        except EncodeError as exc:
            result = RunResult(status="error", error=ErrorInfo("EncodeError", str(exc)))
        except Exception as exc:
            if executed and not finished:
                await self._retire()
            result = RunResult(
                status="error",
                error=ErrorInfo(str(getattr(exc, "kind", type(exc).__name__)), str(exc)),
            )
        finally:
            # Guest-created tasks must not turn a finished run into detached host work.
            tasks = tuple(self._host_tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        queue.put_nowait(result.completed_event())

    async def _request(self, message: dict[str, Any]) -> dict[str, Any]:
        connection = self._connection
        if connection is None:
            raise SessionClosedError("Worker connection is closed")
        request_id = str(message.get("id") or uuid4())
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            await connection.send(encode_message({**message, "id": request_id}))
            return await future
        finally:
            self._pending.pop(request_id, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()

    async def _read_messages(self) -> None:
        connection = self._connection
        assert connection is not None
        try:
            while True:
                self._route_message(decode_message(await connection.receive()), connection)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._state = "failed"
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(exc)
            # Decoding can fail after transport framing succeeds, including while
            # idle. Reclaim the connection here, not through Session.close(), which
            # joins this reader. Shield cleanup against concurrent owner shutdown.
            await _finish_cleanup(asyncio.create_task(connection.close()))

    def _route_message(self, message: dict[str, Any], connection: WorkerConnection) -> None:
        """Route one record without retaining it in the long-lived reader coroutine."""
        kind = message.get("type")
        if kind == "event":
            if message.get("id") == self._execution_id and self._events is not None:
                event = RunEvent(str(message["kind"]), dict(message.get("data") or {}))
                if event.kind == "stdout":
                    self._stdout.append(str(event.data.get("text", "")))
                elif event.kind == "stderr":
                    self._stderr.append(str(event.data.get("text", "")))
                self._events.put_nowait(event)
        elif kind == "host.call":
            if not self.is_running or self._active is None or self._active.done():
                raise RuntimeError("Worker attempted a host operation outside execution")
            if self._tool_host == "executor" and message.get("target") == "tools":
                raise RuntimeError("Backend attempted to execute a tool on the application host")
            task = asyncio.create_task(self._host_call(message, connection))
            self._host_tasks.add(task)
            task.add_done_callback(self._host_tasks.discard)
        else:
            future = self._pending.get(str(message.get("id")))
            if future is not None and not future.done():
                future.set_result(message)

    async def _host_call(self, message: dict[str, Any], connection: WorkerConnection) -> None:
        self._enter_work()
        target, method = str(message["target"]), str(message["method"])
        arguments = dict(message.get("kwargs") or {})
        data = {
            "target": target,
            "method": method,
            "arguments": arguments,
            "request_id": message["id"],
        }
        if target == "tools" and method == "call":
            data["name"] = arguments.get("name")
        self._emit(RunEvent(f"{target}.{method}.started", data))
        try:
            if target == "tools":
                value = await self.runtime._call_local_tools(
                    method, arguments, session_id=self.id, caller="interpreter"
                )
            else:
                value = await self.runtime.call(
                    target, method, arguments, session_id=self.id, caller="interpreter"
                )
            response = {"type": "host.result", "id": message["id"], "ok": True, "value": value}
            self._emit(RunEvent(f"{target}.{method}.completed", data))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error = {
                "kind": str(getattr(exc, "kind", type(exc).__name__)),
                "message": str(exc),
                "traceback": None,
            }
            response = {"type": "host.result", "id": message["id"], "ok": False, "error": error}
            self._emit(RunEvent(f"{target}.{method}.failed", {**data, "error": error}))
        task = asyncio.current_task()
        assert task is not None
        self._host_sending.add(task)
        try:
            if self._connection is connection and self.is_running:
                try:
                    await connection.send(encode_message(response))
                except EncodeError as exc:
                    await connection.send(
                        encode_message(
                            {
                                "type": "host.result",
                                "id": message["id"],
                                "ok": False,
                                "error": {
                                    "kind": "EncodeError",
                                    "message": str(exc),
                                    "traceback": None,
                                },
                            }
                        )
                    )
        except Exception as exc:
            self._state = "failed"
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(exc)
        finally:
            self._host_sending.discard(task)

    def _emit(self, event: RunEvent) -> None:
        if self._events is not None:
            self._events.put_nowait(event)

    def as_tool(
        self,
        *,
        name: str = "python_code",
        description: str | None = None,
        timeout: float = 60.0,
        include_events: bool = False,
    ) -> CodeExecutionTool:
        """Borrow this session as an agent tool with a host-controlled time limit."""
        from marionette.agent_tool import CodeExecutionTool

        return CodeExecutionTool(
            self, name=name, description=description, timeout=timeout, include_events=include_events
        )
