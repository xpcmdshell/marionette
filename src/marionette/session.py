from __future__ import annotations

import asyncio
import contextlib
import json
import math
import weakref
from collections.abc import AsyncGenerator, Coroutine, Mapping
from contextlib import asynccontextmanager
from contextvars import Context, ContextVar, copy_context
from typing import TYPE_CHECKING, Any, Self
from uuid import uuid4

from marionette.approvals import ApprovalRequiredError
from marionette.boundary import (
    BoundaryContext,
    BoundaryRequest,
    BoundaryResult,
    _execution_clock_controls,
    call_boundary,
    validate_session_context,
)
from marionette.executors._process import _finish_cleanup
from marionette.guest import encode_wire
from marionette.results import ErrorInfo, RunEvent, RunResult, RunStream
from marionette.services import Tools
from marionette.wire import EncodeError, decode_message, encode_message

if TYPE_CHECKING:
    from marionette.agent_tool import CodeExecutionTool, OutputBudget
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


def _workflow_invoke_code(name: str, arguments: Mapping[str, Any]) -> str:
    if not isinstance(name, str) or not name.isidentifier() or name.startswith("_"):
        raise ValueError(f"Invalid workflow name: {name!r}")
    encoded = json.dumps(encode_wire(dict(arguments)), separators=(",", ":"))
    return (
        "async def __mrn_invoke_workflow():\n"
        "    import base64, json\n"
        "    def _dec(v):\n"
        "        if isinstance(v, dict):\n"
        "            if set(v) == {'__marionette_bytes__'}:\n"
        "                return base64.b64decode(v['__marionette_bytes__'].encode('ascii'))\n"
        "            return {k: _dec(x) for k, x in v.items()}\n"
        "        if isinstance(v, list):\n"
        "            return [_dec(x) for x in v]\n"
        "        return v\n"
        f"    return await workflows.invoke({name!r}, **_dec(json.loads({encoded!r})))\n"
        "try:\n"
        "    __mrn_wf_result = await __mrn_invoke_workflow()\n"
        "finally:\n"
        "    globals().pop('__mrn_invoke_workflow', None)\n"
        "globals().pop('__mrn_wf_result')\n"
    )


class _ExecutionClock:
    """Compute deadline that can pause while host middleware awaits human approval."""

    def __init__(self, deadline: float | None) -> None:
        self._remaining = deadline
        self._pause_count = 0
        self._started_at: float | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._task: asyncio.Task[Any] | None = None
        self._timed_out = False

    def _arm(self) -> None:
        if self._remaining is None or self._task is None or self._task.done():
            return
        loop = asyncio.get_running_loop()
        self._started_at = loop.time()
        self._timer = loop.call_later(self._remaining, self._on_timeout)

    def _disarm(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _on_timeout(self) -> None:
        self._timer = None
        self._timed_out = True
        if self._task is not None and not self._task.done():
            self._task.cancel()

    def pause(self) -> None:
        self._pause_count += 1
        if self._pause_count == 1 and self._remaining is not None and self._started_at is not None:
            elapsed = asyncio.get_running_loop().time() - self._started_at
            self._remaining = max(0.0, self._remaining - elapsed)
            self._started_at = None
            self._disarm()

    def resume(self) -> None:
        if self._pause_count <= 0:
            return
        self._pause_count -= 1
        if self._pause_count == 0 and not self._timed_out:
            self._arm()

    async def run(self, coro: Coroutine[Any, Any, Any]) -> Any:
        token = _execution_clock_controls.set((self.pause, self.resume))
        try:
            if self._remaining is None:
                return await coro
            self._task = asyncio.create_task(coro)
            self._arm()
            try:
                return await self._task
            except asyncio.CancelledError:
                if self._timed_out:
                    raise TimeoutError("Execution timed out") from None
                self._disarm()
                if not self._task.done():
                    self._task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await self._task
                raise
            finally:
                self._disarm()
        finally:
            _execution_clock_controls.reset(token)


class Session:
    """One interpreter. Forced termination retires it rather than hiding lost Python state."""

    def __init__(
        self,
        runtime: Runtime,
        *,
        executor: Executor,
        timeout: float | None = None,
        sync_deps: bool = True,
        context: Mapping[str, Any] | None = None,
    ) -> None:
        runtime._validate_executor(executor)
        self.runtime = runtime
        self.executor = executor
        self.id = str(uuid4())
        self.timeout = _timeout(timeout)
        self.context = validate_session_context(context)
        self._context_bound = bool(self.context)
        self._binding = False
        self._has_executed = False
        self._startup_sync_active = False
        self._sync_deps = sync_deps
        self._state = "new"
        self._start_lock = asyncio.Lock()
        self._borrowed_tool_lock = asyncio.Lock()
        self._connection: WorkerConnection | None = None
        self._opening: asyncio.Task[WorkerConnection] | None = None
        self._reader: asyncio.Task[None] | None = None
        self._active: asyncio.Task[None] | None = None
        self._active_clock: _ExecutionClock | None = None
        self._active_context: Context | None = None
        self._pending_approvals: dict[str, dict[str, Any]] = {}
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
    def namespaces(self) -> frozenset[str]:
        return self.runtime.namespaces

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
                            "context": dict(self.context),
                            "manifest": {
                                "tools": self.runtime._tool_manifest
                                if self.executor.tool_host == "application"
                                else [],
                                "namespaces": sorted(self.namespaces),
                                "workflows": self.runtime._workflows.list()
                                if self.runtime._workflows is not None
                                else [],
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
                    if (
                        self._sync_deps
                        and self.runtime._deps is not None
                        and self.runtime._deps.list()
                    ):
                        self._startup_sync_active = True
                        try:
                            result = await self.run(
                                "await deps.sync()", timeout=self.executor.startup_timeout
                            )
                        finally:
                            self._startup_sync_active = False
                            # Startup dependency sync does not count as user execution;
                            # a newly synced warm session may still bind caller context once.
                            self._has_executed = False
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
            method,
            arguments,
            session_id=self.id,
            caller="sdk",
            execution_id=None,
            metadata=self.context,
        )

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def bind_context(self, context: Mapping[str, Any]) -> None:
        """Bind caller context once on a pristine, unexecuted open session (used by SessionPool)."""
        if not self.is_running:
            raise SessionClosedError("Session is not running; open a new session")
        if self._has_executed:
            raise RuntimeError("Cannot bind context after code has executed in this session")
        if self._context_bound:
            raise RuntimeError("Session context has already been bound")
        if self._active is not None or self._binding:
            raise SessionBusyError("Session already has an active operation")
        validated = validate_session_context(context)
        self._binding = True
        try:
            if self._tool_host == "executor":
                try:
                    reply = await self._request(
                        {"type": "session.bind", "context": dict(validated)}
                    )
                    if reply.get("type") != "session.bound":
                        raise RuntimeError(f"Tool host rejected context binding: {reply!r}")
                except BaseException:
                    await self._retire()
                    raise
            self.context = validated
            self._context_bound = True
        finally:
            self._binding = False

    async def run(self, code: str, *, timeout: float | None = None) -> RunResult:
        async with self.stream(code, timeout=timeout) as stream:
            async for _ in stream:
                pass
        return stream.result

    async def invoke_workflow(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
        **kwargs: Any,
    ) -> RunResult:
        """Invoke a persisted workflow deterministically without an LLM in the loop."""
        if not self.is_running:
            raise SessionClosedError("Session is not running; open a new session")
        if "workflows" not in self.namespaces:
            raise PermissionError("The workflows namespace is disabled")
        merged = {**dict(arguments or {}), **kwargs}
        return await self.run(_workflow_invoke_code(name, merged), timeout=timeout)

    @asynccontextmanager
    async def stream(self, code: str, *, timeout: float | None = None) -> AsyncGenerator[RunStream]:
        if not self.is_running:
            raise SessionClosedError("Session is not running; open a new session")
        if self._active is not None or self._binding:
            raise SessionBusyError("Session already has an active execution")
        if not self._startup_sync_active:
            self._has_executed = True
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

        events = RunStream(iterate())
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
            # Acquisition may finish after cancellation was requested. The
            # result is still owned here even if start() never received it.
            with contextlib.suppress(asyncio.CancelledError, Exception):
                connection = await opening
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
        context = BoundaryContext(
            caller="interpreter",
            session_id=self.id,
            execution_id=self._execution_id,
            metadata=self.context,
        )
        self._pending_approvals = {}
        queue.put_nowait(RunEvent("run.started", {"code": code, "timeout": timeout}))

        async def execute(next_request: BoundaryRequest, _: BoundaryContext) -> BoundaryResult:
            nonlocal executed, finished
            if executed:
                raise RuntimeError("Execution middleware may invoke an execution only once")
            executed = True
            clock = _ExecutionClock(_timeout(next_request.arguments.get("timeout")))
            self._active_clock = clock

            async def run_worker() -> dict[str, Any]:
                # Snapshot execution ContextVars (active OTel span, compute clock controls,
                # caller correlation IDs) so host.call tasks spawned by the reader inherit them.
                self._active_context = copy_context()
                exec_msg: dict[str, Any] = {
                    "type": "exec",
                    "id": self._execution_id,
                    "code": str(next_request.arguments["code"]),
                }
                if self._startup_sync_active:
                    exec_msg["startup_sync"] = True
                response = await self._request(exec_msg)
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
                return response

            try:
                response = await clock.run(run_worker())
            finally:
                self._active_clock = None
                self._active_context = None
            finished = True
            error = response.get("error")
            pending_approval = self._select_pending_approval(error)
            status = str(response.get("status") or ("error" if error else "ok"))
            if (
                pending_approval is not None
                and isinstance(error, dict)
                and error.get("kind") == "approval_required"
            ):
                status = "approval_required"
            return BoundaryResult(
                RunResult(
                    status=status,
                    value=response.get("value"),
                    stdout="".join(self._stdout),
                    stderr="".join(self._stderr),
                    error=ErrorInfo(**error) if error else None,
                    pending_approval=pending_approval if status == "approval_required" else None,
                )
            )

        try:
            result = (await call_boundary(self.runtime.middleware, request, context, execute)).value
            if not isinstance(result, RunResult):
                raise TypeError("Execution middleware must return a RunResult")
        except ApprovalRequiredError as exc:
            result = RunResult(
                status="approval_required",
                stdout="".join(self._stdout),
                stderr="".join(self._stderr),
                error=ErrorInfo("approval_required", str(exc)),
                pending_approval=exc.approval.to_dict(),
            )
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
                elif event.kind.endswith(".approval_required"):
                    approval = event.data.get("approval")
                    if isinstance(approval, dict) and approval.get("id"):
                        self._pending_approvals[str(approval["id"])] = dict(approval)
                self._events.put_nowait(event)
        elif kind == "host.call":
            if not self.is_running or self._active is None or self._active.done():
                raise RuntimeError("Worker attempted a host operation outside execution")
            if self._tool_host == "executor" and message.get("target") == "tools":
                raise RuntimeError("Backend attempted to execute a tool on the application host")
            task = asyncio.create_task(
                self._host_call(message, connection),
                context=self._active_context.copy() if self._active_context is not None else None,
            )
            self._host_tasks.add(task)
            task.add_done_callback(self._host_tasks.discard)
        else:
            future = self._pending.get(str(message.get("id")))
            if future is not None and not future.done():
                future.set_result(message)

    async def _host_call(self, message: dict[str, Any], connection: WorkerConnection) -> None:
        self._enter_work()
        clock = self._active_clock
        clock_token = (
            _execution_clock_controls.set((clock.pause, clock.resume))
            if clock is not None
            else None
        )
        target, method = str(message["target"]), str(message["method"])
        arguments = dict(message.get("kwargs") or {})
        data = {
            "target": target,
            "method": method,
            "arguments": arguments,
            "request_id": message["id"],
        }
        if target == "artifacts" and method == "save":
            # Report the write without duplicating the artifact in every lifecycle event.
            # Middleware and storage still receive the complete arguments.
            data["arguments"] = {key: value for key, value in arguments.items() if key != "data"}
        if target == "tools" and method == "call":
            data["name"] = arguments.get("name")
        self._emit(RunEvent(f"{target}.{method}.started", data))
        try:
            if target == "tools":
                value = await self.runtime._call_local_tools(
                    method,
                    arguments,
                    session_id=self.id,
                    caller="interpreter",
                    execution_id=self._execution_id,
                    metadata=self.context,
                )
            else:
                value = await self.runtime.call(
                    target,
                    method,
                    arguments,
                    session_id=self.id,
                    caller="interpreter",
                    execution_id=self._execution_id,
                    metadata=self.context,
                )
            response = {"type": "host.result", "id": message["id"], "ok": True, "value": value}
            self._emit(RunEvent(f"{target}.{method}.completed", data))
        except asyncio.CancelledError:
            raise
        except ApprovalRequiredError as exc:
            approval_dict = exc.approval.to_dict()
            self._pending_approvals[exc.approval.id] = approval_dict
            error = {
                "kind": "approval_required",
                "message": str(exc),
                "traceback": None,
            }
            response = {"type": "host.result", "id": message["id"], "ok": False, "error": error}
            self._emit(
                RunEvent(
                    f"{target}.{method}.approval_required",
                    {**data, "approval": approval_dict},
                )
            )
        except Exception as exc:
            error = {
                "kind": str(getattr(exc, "kind", type(exc).__name__)),
                "message": str(exc),
                "traceback": None,
            }
            response = {"type": "host.result", "id": message["id"], "ok": False, "error": error}
            self._emit(RunEvent(f"{target}.{method}.failed", {**data, "error": error}))
        finally:
            if clock_token is not None:
                _execution_clock_controls.reset(clock_token)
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

    def _select_pending_approval(self, error: Any) -> dict[str, Any] | None:
        if not self._pending_approvals:
            return None
        message = str(error.get("message") or "") if isinstance(error, dict) else ""
        for approval_id, record in self._pending_approvals.items():
            if approval_id in message:
                return dict(record)
        return dict(next(reversed(self._pending_approvals.values())))

    def _emit(self, event: RunEvent) -> None:
        if self._events is not None:
            self._events.put_nowait(event)

    def as_tool(
        self,
        *,
        name: str = "python_code",
        description: str | None = None,
        timeout: float | None = None,
        include_events: bool = False,
        output_budget: OutputBudget | None = None,
    ) -> CodeExecutionTool:
        """Borrow this session as an agent tool with a host-controlled time limit."""
        from marionette.agent_tool import TOOL_TIMEOUT_SECONDS, CodeExecutionTool

        if timeout is None:
            timeout = self.timeout if self.timeout is not None else TOOL_TIMEOUT_SECONDS
        return CodeExecutionTool(
            self,
            name=name,
            description=description,
            timeout=timeout,
            include_events=include_events,
            output_budget=output_budget,
        )
