from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Self
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import uuid4

import httpx
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from marionette._websocket import receive_packet, send_packet
from marionette.boundary import validate_session_context
from marionette.executors._process import _finish_cleanup
from marionette.guest import decode_wire, encode_wire
from marionette.results import RunEvent, RunResult, RunStream
from marionette.services import Artifacts, Dependencies, Tools, Workflows, make_services
from marionette.session import SessionBusyError, SessionClosedError, _workflow_invoke_code
from marionette.wire import DecodeError, FrameDecoder, decode_message, encode_message

if TYPE_CHECKING:
    from marionette.agent_tool import AgentSession, CodeExecutionTool, OutputBudget


class RemoteRuntimeError(RuntimeError):
    """An authenticated Runtime operation failed on the satellite."""

    def __init__(self, message: str, *, kind: str = "remote_error") -> None:
        super().__init__(message)
        self.kind = kind


class RemoteRuntimeUnauthorizedError(RemoteRuntimeError):
    def __init__(self, message: str = "Bearer authentication required") -> None:
        super().__init__(message, kind="unauthorized")


@dataclass(slots=True)
class RuntimeClient:
    """Client facade for a hosted Runtime served by :class:`SatelliteServer`."""

    base_url: str
    token: str | None
    insecure: bool = False
    request_timeout: float = 30.0
    _http: httpx.AsyncClient | None = field(default=None, init=False, repr=False)
    _state: str = field(default="new", init=False, repr=False)
    _sessions: set[RemoteSession] = field(default_factory=set, init=False, repr=False)
    artifacts: Artifacts = field(init=False)
    workflows: Workflows = field(init=False)
    deps: Dependencies = field(init=False)

    def __post_init__(self) -> None:
        self.base_url = _http_url(self.base_url).rstrip("/")
        if not self.insecure and not self.token:
            raise ValueError("RuntimeClient token is required unless insecure=True")
        if self.request_timeout <= 0:
            raise ValueError("request_timeout must be positive")
        self.artifacts, self.workflows, self.deps = make_services(self.call)

    @classmethod
    def connect(
        cls,
        url: str,
        *,
        token: str | None,
        insecure: bool = False,
        request_timeout: float = 30.0,
    ) -> Self:
        """Build an async context manager for a hosted Runtime."""

        return cls(url, token, insecure=insecure, request_timeout=request_timeout)

    @property
    def is_running(self) -> bool:
        return self._state == "open"

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> Self:
        if self.is_running:
            return self
        if self._state != "new":
            raise RuntimeError("A closed RuntimeClient cannot be reopened")
        headers = {} if self.insecure else {"Authorization": f"Bearer {self.token}"}
        self._http = httpx.AsyncClient(
            base_url=self.base_url,
            headers=headers,
            timeout=self.request_timeout,
        )
        self._state = "open"
        return self

    async def close(self) -> None:
        if self._state == "closed":
            return
        # Close admission before snapshotting so no concurrent open() registers
        # a new server session after close() begins draining.
        self._state = "closing"
        sessions = tuple(self._sessions)
        results = await asyncio.gather(
            *(session.close() for session in sessions), return_exceptions=True
        )
        http = self._http
        self._http = None
        if http is not None:
            await http.aclose()
        self._state = "closed"
        errors = [result for result in results if isinstance(result, BaseException)]
        if errors:
            raise BaseExceptionGroup("Failed to close remote sessions", errors)

    def session(
        self,
        *,
        timeout: float | None = None,
        sync_deps: bool = True,
        context: Mapping[str, Any] | None = None,
    ) -> RemoteSession:
        return RemoteSession(self, timeout=timeout, sync_deps=sync_deps, context=context)

    def agent_session(
        self,
        *,
        timeout: float = 60.0,
        include_events: bool = False,
        tool_name: str = "python_code",
        tool_description: str | None = None,
        reset_tool_name: str = "reset_session",
        context: Mapping[str, Any] | None = None,
        output_budget: OutputBudget | None = None,
    ) -> AgentSession:
        """Configure a serialized, resettable remote session handle with agent tool adapters."""
        from marionette.agent_tool import AgentSession

        return AgentSession(
            self,
            timeout=timeout,
            include_events=include_events,
            tool_name=tool_name,
            tool_description=tool_description,
            reset_tool_name=reset_tool_name,
            context=context,
            output_budget=output_budget,
        )

    async def call(
        self,
        target: str,
        method: str,
        arguments: dict[str, Any],
        *,
        session_id: str | None = None,
        caller: str = "sdk",
    ) -> Any:
        if target == "tools" and session_id is None:
            raise ValueError("Tool operations require a session; use session.tools")
        payload = {
            "target": target,
            "method": method,
            "arguments": dict(arguments),
            "session_id": session_id,
            "caller": caller,
        }
        result = await self._request("POST", "/call", payload)
        return result.get("value") if isinstance(result, dict) and result.get("ok") else result

    async def _connect_session(self) -> ClientConnection:
        headers = {} if self.insecure else {"Authorization": f"Bearer {self.token}"}
        try:
            return await connect(
                _session_url(self.base_url),
                additional_headers=headers,
                open_timeout=self.request_timeout,
                compression=None,
            )
        except InvalidStatus as exc:
            if exc.response.status_code in {401, 403}:
                raise RemoteRuntimeUnauthorizedError() from exc
            raise RemoteRuntimeError(f"Unable to open hosted session: {exc}") from exc
        except TimeoutError as exc:
            raise httpx.ConnectTimeout("Timed out connecting to the satellite") from exc
        except OSError as exc:
            raise RemoteRuntimeError(f"Unable to open hosted session: {exc}") from exc

    async def _delete_session(self, session: RemoteSession) -> None:
        session_id = session._session_id
        if session_id is None:
            return
        try:
            await self._request("DELETE", f"/sessions/{quote(session_id, safe='')}", None)
        except RemoteRuntimeError as exc:
            if exc.kind != "not_found":
                raise

    async def _cancel_session(self, session: RemoteSession) -> None:
        if session._session_id is None or not session.is_running:
            return
        await self._request("POST", f"/sessions/{quote(session._session_id, safe='')}/cancel", {})

    async def _request(
        self, method: str, path: str, payload: dict[str, Any] | None
    ) -> dict[str, Any]:
        if self._http is None or self._state not in {"open", "closing"}:
            raise RuntimeError("Enter RuntimeClient before using it")
        body = None if payload is None else encode_wire(payload)
        response = await self._http.request(method, path, json=body)
        try:
            data = decode_wire(response.json())
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            raise RemoteRuntimeError(
                f"Invalid satellite response ({response.status_code})"
            ) from exc
        if not isinstance(data, dict):
            raise RemoteRuntimeError("Satellite response must be an object")
        if response.status_code == 401:
            error = dict(data.get("error") or {})
            raise RemoteRuntimeUnauthorizedError(
                str(error.get("message") or "Bearer authentication required")
            )
        if response.status_code >= 400:
            error = dict(data.get("error") or {})
            raise RemoteRuntimeError(
                str(
                    error.get("message")
                    or f"Satellite request failed with HTTP {response.status_code}"
                ),
                kind=str(error.get("kind") or "remote_error"),
            )
        return data


@dataclass(eq=False, slots=True)
class RemoteSession:
    """A server-owned Runtime session with scoped incremental streams."""

    client: RuntimeClient
    timeout: float | None = None
    sync_deps: bool = True
    context: Mapping[str, Any] | None = None
    _session_id: str | None = field(default=None, init=False, repr=False)
    _namespaces: frozenset[str] | None = field(default=None, init=False, repr=False)
    _state: str = field(default="new", init=False, repr=False)
    _active: bool = field(default=False, init=False, repr=False)
    _start_lock: asyncio.Lock = field(init=False, repr=False)
    _borrowed_tool_lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)
    _socket: ClientConnection | None = field(default=None, init=False, repr=False)
    _opening: asyncio.Task[None] | None = field(default=None, init=False, repr=False)
    _closing: asyncio.Task[None] | None = field(default=None, init=False, repr=False)
    _decoder: FrameDecoder = field(default_factory=FrameDecoder, init=False, repr=False)
    tools: Tools = field(init=False)

    def __post_init__(self) -> None:
        self.context = validate_session_context(self.context)
        self._start_lock = asyncio.Lock()
        self.tools = Tools(self._call_tools)

    async def _call_tools(self, target: str, method: str, arguments: dict[str, Any]) -> Any:
        if not self.is_running:
            raise SessionClosedError("Remote session is not running; open a new session")
        try:
            return await self.client.call(
                target, method, arguments, session_id=self.id, caller="sdk"
            )
        except (asyncio.CancelledError, httpx.RequestError):
            # Losing the HTTP caller does not stop an already-dispatched tool.
            # Retire its server-owned session before releasing ownership.
            await _finish_cleanup(asyncio.create_task(self.close()))
            raise

    @property
    def namespaces(self) -> frozenset[str]:
        if self._namespaces is None:
            raise RuntimeError("Start the session to discover the satellite's namespaces")
        return self._namespaces

    @property
    def id(self) -> str:
        return self._session_id or ""

    @property
    def is_running(self) -> bool:
        return (
            self._state == "open" and self._socket is not None and self._socket.close_code is None
        )

    async def __aenter__(self) -> Self:
        return await self.start()

    async def start(self) -> Self:
        """Open a server-owned interpreter and provision its configured dependencies."""
        async with self._start_lock:
            if self.is_running:
                return self
            if self._state != "new":
                raise SessionClosedError(
                    "A closed session cannot be reopened; create a new session"
                )
            if not self.client.is_running:
                raise RuntimeError("Enter RuntimeClient before opening a session")
            self._state = "starting"
            self.client._sessions.add(self)
            caller = asyncio.current_task()
            assert caller is not None
            cancellations = caller.cancelling()
            self._opening = asyncio.create_task(self._open())
            try:
                await self._opening
                if self._state != "starting":
                    raise SessionClosedError("Remote session closed during startup")
                self._state = "open"
            except BaseException as exc:
                self._state = "closed"
                await self._disconnect()
                self.client._sessions.discard(self)
                if (
                    isinstance(exc, asyncio.CancelledError)
                    and self._closing is not None
                    and caller.cancelling() <= cancellations
                ):
                    raise SessionClosedError("Remote session closed during startup") from None
                if isinstance(exc, TimeoutError):
                    raise httpx.ReadTimeout("Timed out waiting for the satellite session") from exc
                if isinstance(exc, ConnectionClosed):
                    raise RemoteRuntimeError("Remote session disconnected during startup") from exc
                raise
            finally:
                self._opening = None
            return self

    async def _open(self) -> None:
        async with asyncio.timeout(self.client.request_timeout):
            self._socket = await self.client._connect_session()
            await send_packet(
                self._socket.send,
                encode_message(
                    {
                        "type": "open",
                        "id": "open",
                        "timeout": self.timeout,
                        "sync_deps": self.sync_deps,
                        "context": dict(self.context or {}),
                    }
                ),
            )
            response = await self._receive(self._socket, "open")
            if response["type"] == "error":
                error = response["error"]
                raise RemoteRuntimeError(error["message"], kind=error["kind"])
            if response["type"] != "ready":
                raise RemoteRuntimeError("Expected a ready response from the satellite")
            self._session_id = response["session_id"]
            self._namespaces = frozenset(response["namespaces"])

    async def _receive(self, socket: ClientConnection, request_id: str) -> dict[str, Any]:
        try:
            packet = await receive_packet(socket.recv, self._decoder)
            response = decode_message(packet)
        except ConnectionClosed as exc:
            raise RemoteRuntimeError("Remote session stream disconnected") from exc
        except DecodeError as exc:
            raise RemoteRuntimeError("Invalid satellite stream message") from exc
        if response["id"] != request_id:
            raise RemoteRuntimeError("Unexpected satellite response ID")
        return response

    async def _disconnect(self) -> None:
        socket, self._socket = self._socket, None
        if socket is not None:
            await _finish_cleanup(asyncio.create_task(socket.close()))
        self._decoder.clear()

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._closing is None:
            self._state = "closed"
            self._closing = asyncio.create_task(self._close())
        await _finish_cleanup(self._closing)

    async def _close(self) -> None:
        opening = self._opening
        if opening is not None:
            opening.cancel()
            await asyncio.gather(opening, return_exceptions=True)
        try:
            # DELETE waits for worker disposal and reports errors. Losing the
            # owning socket also reclaims the worker if DELETE cannot be delivered.
            await self.client._delete_session(self)
        finally:
            await self._disconnect()
            self._active = False
        self.client._sessions.discard(self)

    async def cancel(self) -> None:
        if not self._active or not self.is_running:
            return
        try:
            await self.client._cancel_session(self)
        finally:
            await self.close()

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
        """Invoke a persisted workflow deterministically on the hosted satellite."""
        if not self.is_running:
            raise SessionClosedError("Remote session is not running; open a new session")
        if "workflows" not in self.namespaces:
            raise PermissionError("The workflows namespace is disabled")
        merged = {**dict(arguments or {}), **kwargs}
        return await self.run(_workflow_invoke_code(name, merged), timeout=timeout)

    def _decode_stream_event(self, message: dict[str, Any]) -> tuple[RunEvent, bool]:
        kind = message.get("type")
        if kind == "event":
            event = RunEvent(
                kind=str(message.get("kind") or ""),
                data=dict(message.get("data") or {}),
                **({"timestamp": str(message["timestamp"])} if message.get("timestamp") else {}),
            )
            finished = event.kind == "run.completed"
            if finished and str(event.data.get("status")) in {"timeout", "interrupted"}:
                self._state = "closed"
            return event, finished
        if kind == "error":
            return (
                RunEvent(
                    kind="run.completed",
                    data={
                        "status": "error",
                        "value": None,
                        "stdout": "",
                        "stderr": "",
                        "error": dict(message.get("error") or {}),
                    },
                ),
                True,
            )
        raise RemoteRuntimeError(f"Unexpected stream message: {message!r}")

    @asynccontextmanager
    async def stream(self, code: str, *, timeout: float | None = None) -> AsyncGenerator[RunStream]:
        if not self.is_running:
            raise SessionClosedError("Remote session is not running; open a new session")
        if self._active:
            raise SessionBusyError("Session already has an active execution")
        self._active = True
        socket = self._socket
        assert socket is not None
        finished = False
        try:
            request_id = str(uuid4())
            try:
                await send_packet(
                    socket.send,
                    encode_message(
                        {"type": "exec", "id": request_id, "code": code, "timeout": timeout}
                    ),
                )
            except ConnectionClosed as exc:
                raise RemoteRuntimeError("Remote session stream disconnected") from exc

            async def events() -> AsyncIterator[RunEvent]:
                nonlocal finished
                while not finished:
                    message = await self._receive(socket, request_id)
                    event, finished = self._decode_stream_event(message)
                    yield event

            yield RunStream(events())
        finally:
            self._active = False
            if not finished:
                # We stopped consuming a possibly partial packet. A graceful close can
                # block behind queued result chunks once WebSocket reads are paused.
                socket.transport.abort()
                await self.close()

    def as_tool(
        self,
        *,
        name: str = "python_code",
        description: str | None = None,
        timeout: float | None = None,
        include_events: bool = False,
        output_budget: OutputBudget | None = None,
    ) -> CodeExecutionTool:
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


def _http_url(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https", "ws", "wss"} or not parsed.netloc:
        raise ValueError("RuntimeClient url must use an http(s) or ws(s) URL")
    scheme = "https" if parsed.scheme in {"https", "wss"} else "http"
    return urlunsplit((scheme, parsed.netloc, parsed.path, parsed.query, parsed.fragment))


def _session_url(url: str) -> str:
    parsed = urlsplit(url)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    path = parsed.path.rstrip("/") + "/sessions"
    return urlunsplit((scheme, parsed.netloc, path, "", ""))
