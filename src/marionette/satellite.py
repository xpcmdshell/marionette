from __future__ import annotations

import asyncio
import contextlib
import hmac
import inspect
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

from marionette.boundary import validate_session_context
from marionette.executors.base import Executor, WorkerConnection
from marionette.guest import decode_wire, encode_wire
from marionette.runtime import Runtime
from marionette.session import SessionBusyError
from marionette.wire import CHUNK_BYTES, FrameDecoder, frame_header

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class SatelliteServer:
    """HTTP and WebSocket frontend for a hosted :class:`Runtime`."""

    runtime: Runtime
    executor_factory: Callable[[], Executor]
    auth_token: str | None = None
    authenticate: (
        Callable[
            [dict[str, str]],
            Mapping[str, Any] | None | Awaitable[Mapping[str, Any] | None],
        ]
        | None
    ) = None
    insecure: bool = False
    host: str = "127.0.0.1"
    port: int = 0
    max_timeout: float | None = None
    health_metadata: dict[str, Any] | None = None
    allowed_origins: Sequence[str] = ()
    _uvicorn: uvicorn.Server | None = field(default=None, init=False, repr=False)
    _serve_task: asyncio.Task[None] | None = field(default=None, init=False, repr=False)
    _sessions: dict[str, Any] = field(default_factory=dict, init=False, repr=False)
    _session_lock: asyncio.Lock = field(init=False, repr=False)
    # Connections need not be hashable or use identity-based equality.
    _workers: dict[int, WorkerConnection] = field(default_factory=dict, init=False, repr=False)
    _runtime_owned: bool = field(default=False, init=False, repr=False)
    app: Starlette = field(init=False)

    def __post_init__(self) -> None:
        if self.auth_token and self.authenticate is not None:
            raise ValueError("auth_token and authenticate are mutually exclusive")
        if self.insecure and (self.auth_token or self.authenticate is not None):
            raise ValueError("auth_token/authenticate and insecure are mutually exclusive")
        if not self.insecure and not self.auth_token and self.authenticate is None:
            raise ValueError("auth_token or authenticate is required unless insecure=True")
        if self.max_timeout is not None and self.max_timeout <= 0:
            raise ValueError("max_timeout must be positive")
        if isinstance(self.allowed_origins, (str, bytes)) or not isinstance(
            self.allowed_origins, Sequence
        ):
            raise TypeError("allowed_origins must be a sequence of origin strings")
        self.allowed_origins = tuple(str(origin) for origin in self.allowed_origins)
        self._uvicorn: uvicorn.Server | None = None
        self._serve_task: asyncio.Task[None] | None = None
        self._sessions: dict[str, Any] = {}
        self._session_lock = asyncio.Lock()
        self._workers = {}
        self._runtime_owned = False
        self.app = Starlette(routes=self._routes(), lifespan=self._lifespan)

    @property
    def url(self) -> str:
        server = self._uvicorn
        if server is None or not getattr(server, "servers", None):
            raise RuntimeError("Satellite server is not started")
        sockets = server.servers[0].sockets
        if not sockets:
            raise RuntimeError("Satellite server has no listening socket")
        host, port = sockets[0].getsockname()[:2]
        if host in {"0.0.0.0", "::"}:
            host = "127.0.0.1"
        return f"http://{host}:{port}"

    async def __aenter__(self) -> SatelliteServer:
        await self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def start(self) -> None:
        if self._serve_task is not None:
            if self._serve_task.done():
                await self._serve_task
            return
        config = uvicorn.Config(
            self.app,
            host=self.host,
            port=self.port,
            log_level="warning",
            lifespan="on",
        )
        self._uvicorn = uvicorn.Server(config)
        self._serve_task = asyncio.create_task(self._uvicorn.serve())
        try:
            while not self._uvicorn.started:
                if self._serve_task.done():
                    await self._serve_task
                    raise RuntimeError("Satellite server stopped before startup")
                await asyncio.sleep(0.005)
        except BaseException:
            if self._serve_task is not None and not self._serve_task.done():
                self._uvicorn.should_exit = True
                with contextlib.suppress(BaseException):
                    await self._serve_task
            self._serve_task = None
            self._uvicorn = None
            raise

    async def close(self) -> None:
        sessions = list(self._sessions.values())
        self._sessions.clear()
        workers = tuple(self._workers.values())
        results = await asyncio.gather(
            *(session.close() for session in sessions),
            *(worker.close() for worker in workers),
            return_exceptions=True,
        )
        server = self._uvicorn
        task = self._serve_task
        if server is not None:
            server.should_exit = True
        if task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._serve_task = None
        self._uvicorn = None
        errors = [result for result in results if isinstance(result, BaseException)]
        if errors:
            raise BaseExceptionGroup("Failed to close satellite resources", errors)

    def _routes(self) -> list[Any]:
        return [
            Route("/health", self._health_endpoint, methods=["GET"]),
            Route("/call", self._call_endpoint, methods=["POST"]),
            Route("/sessions", self._create_session_endpoint, methods=["POST"]),
            Route("/sessions/{session_id}", self._delete_session_endpoint, methods=["DELETE"]),
            Route("/sessions/{session_id}/cancel", self._cancel_endpoint, methods=["POST"]),
            WebSocketRoute("/worker", self._worker_endpoint),
            WebSocketRoute("/sessions/{session_id}/stream", self._stream_endpoint),
        ]

    @asynccontextmanager
    async def _lifespan(self, _app: Starlette):
        if not self.runtime.is_running:
            await self.runtime.start()
            self._runtime_owned = True
        try:
            yield
        finally:
            if self._runtime_owned:
                self._runtime_owned = False
                await self.runtime.close()

    async def _health_endpoint(self, _request: Request) -> JSONResponse:
        metadata = dict(self.health_metadata or {})
        return JSONResponse(
            encode_wire(
                {
                    "status": "ok",
                    "auth": "disabled-local-dev" if self.insecure else "bearer-token",
                    "sessions": len(self._sessions),
                    "max_timeout": self.max_timeout,
                    **metadata,
                }
            )
        )

    async def _call_endpoint(self, request: Request) -> JSONResponse:
        denied, auth_context = await self._authorize_http(request)
        if denied is not None:
            return denied
        try:
            payload = await self._json_body(request)
            target = str(payload["target"])
            method = str(payload["method"])
            arguments = dict(payload.get("arguments") or {})
            session_id = payload.get("session_id")
            if target == "tools":
                if session_id is None:
                    raise ValueError("Tool operations require a session; use session.tools")
                session = self._sessions.get(str(session_id))
                if session is None:
                    raise LookupError("Session not found")
                if not self._principal_owns_session(auth_context, session):
                    return self._forbidden_response()
                value = await session._call_tools(target, method, arguments)
            else:
                metadata = auth_context
                if session_id is not None:
                    existing = self._sessions.get(str(session_id))
                    if self.authenticate is not None:
                        if existing is None:
                            return JSONResponse(
                                {"error": _error_info("not_found", "Session not found")},
                                status_code=404,
                            )
                        if not self._principal_owns_session(auth_context, existing):
                            return self._forbidden_response()
                    elif metadata is None and existing is not None:
                        metadata = existing.context
                # HTTP /call clients are always SDK callers, never the guest interpreter.
                value = await self.runtime.call(
                    target,
                    method,
                    arguments,
                    session_id=str(session_id) if session_id is not None else None,
                    caller="sdk",
                    metadata=metadata,
                )
            return JSONResponse(encode_wire({"ok": True, "value": value}))
        except Exception as exc:
            return self._error_response(exc)

    async def _create_session_endpoint(self, request: Request) -> JSONResponse:
        denied, auth_context = await self._authorize_http(request)
        if denied is not None:
            return denied
        try:
            payload = await self._json_body(request)
            timeout = self._request_timeout(payload.get("timeout"))
            session_context = auth_context if auth_context is not None else payload.get("context")
            session = self.runtime.session(
                executor=self.executor_factory(),
                timeout=timeout,
                sync_deps=bool(payload.get("sync_deps", True)),
                context=session_context,
            )
            await session.start()
            async with self._session_lock:
                self._sessions[session.id] = session
            return JSONResponse(encode_wire({"session_id": session.id}))
        except Exception as exc:
            return self._error_response(exc)

    async def _delete_session_endpoint(self, request: Request) -> JSONResponse:
        denied, auth_context = await self._authorize_http(request)
        if denied is not None:
            return denied
        session_id = request.path_params["session_id"]
        session = self._sessions.get(session_id)
        if session is None:
            return JSONResponse(
                {"error": _error_info("not_found", "Session not found")}, status_code=404
            )
        if not self._principal_owns_session(auth_context, session):
            return self._forbidden_response()
        try:
            await session.close()
        except Exception as exc:
            return self._error_response(exc)
        await self._pop_session(session_id)
        return JSONResponse({"closed": True})

    async def _cancel_endpoint(self, request: Request) -> JSONResponse:
        denied, auth_context = await self._authorize_http(request)
        if denied is not None:
            return denied
        session = self._sessions.get(request.path_params["session_id"])
        if session is None:
            return JSONResponse(
                {"error": _error_info("not_found", "Session not found")}, status_code=404
            )
        if not self._principal_owns_session(auth_context, session):
            return self._forbidden_response()
        try:
            await session.cancel()
            return JSONResponse({"cancelled": True})
        except Exception as exc:
            return self._error_response(exc)

    async def _worker_endpoint(self, websocket: WebSocket) -> None:
        if not self._origin_allowed(websocket.headers):
            await websocket.close(code=4403)
            return
        authorized, _ = await self._authenticate_headers(websocket.headers)
        if not authorized:
            await websocket.close(code=4401)
            return
        if self.authenticate is not None:
            await websocket.close(
                code=1008,
                reason="Per-principal authenticate requires RuntimeClient sessions, not /worker",
            )
            return
        await websocket.accept()
        executor = None
        connection = None
        try:
            executor = self.executor_factory()
            self.runtime._validate_executor(executor)
            if executor.tool_host == "application" and self.runtime._tool_config is not None:
                logger.warning(
                    "Rejected /worker connection: server-local tools require RuntimeClient"
                )
                await websocket.close(
                    code=1008,
                    reason="Server-local tools require a hosted RuntimeClient session",
                )
                return
            connection = await asyncio.wait_for(
                executor.open(tools=self.runtime._tool_config)
                if executor.tool_host == "executor"
                else executor.open(),
                timeout=executor.startup_timeout,
            )
            self._workers[id(connection)] = connection
            await self._relay_worker(websocket, connection)
        except (WebSocketDisconnect, EOFError, asyncio.CancelledError):
            pass
        except Exception as exc:
            logger.exception(
                "Satellite worker endpoint failed for executor %s",
                type(executor).__name__ if executor is not None else "unknown",
            )
            with contextlib.suppress(Exception):
                await websocket.close(
                    code=1011,
                    reason=f"Worker failure ({type(exc).__name__})"[:120],
                )
        finally:
            if connection is not None:
                try:
                    await connection.close()
                finally:
                    self._workers.pop(id(connection), None)

    async def _relay_worker(self, websocket: WebSocket, connection: Any) -> None:
        async def to_worker() -> None:
            decoder = FrameDecoder()
            while True:
                packet = decoder.pop()
                if packet is not None:
                    await connection.send(packet)
                    del packet
                    continue
                message = await websocket.receive()
                if message.get("type") == "websocket.disconnect":
                    decoder.eof()
                chunk = message.get("bytes")
                if chunk is None:
                    if message.get("text") is not None:
                        raise ValueError("raw worker endpoint requires binary messages")
                    continue
                decoder.feed(chunk)
                del chunk, message

        async def from_worker() -> None:
            while True:
                packet = await connection.receive()
                await websocket.send_bytes(frame_header(len(packet)))
                for offset in range(0, len(packet), CHUNK_BYTES):
                    await websocket.send_bytes(packet[offset : offset + CHUNK_BYTES])
                del packet

        tasks = {asyncio.create_task(to_worker()), asyncio.create_task(from_worker())}
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _receive_exec_request(self, websocket: WebSocket) -> dict[str, Any] | None:
        request = await websocket.receive()
        if request.get("type") == "websocket.disconnect":
            return None
        payload = request.get("text")
        if payload is None:
            payload = request.get("bytes")
        if isinstance(payload, bytes):
            payload = payload.decode()
        message = decode_wire(json.loads(payload) if isinstance(payload, str) else payload or {})
        if not isinstance(message, dict) or message.get("type") != "exec":
            raise ValueError("stream requires an exec message")
        return message

    async def _forward_stream_events(
        self, websocket: WebSocket, events: Any, request_id: str
    ) -> bool:
        completed = False
        event_iterator = events.__aiter__()
        event_task = asyncio.create_task(event_iterator.__anext__())
        receive_task = asyncio.create_task(websocket.receive())
        try:
            while True:
                done, _ = await asyncio.wait(
                    {event_task, receive_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if receive_task in done:
                    incoming = receive_task.result()
                    if incoming.get("type") == "websocket.disconnect":
                        raise WebSocketDisconnect()
                    receive_task = asyncio.create_task(websocket.receive())
                    continue
                try:
                    event = event_task.result()
                except StopAsyncIteration:
                    return completed
                if event.kind == "run.completed":
                    completed = True
                await websocket.send_text(
                    _wire_text(
                        {
                            "type": "event",
                            "id": request_id,
                            "kind": event.kind,
                            "data": dict(event.data),
                            "timestamp": event.timestamp,
                        }
                    )
                )
                if completed:
                    return True
                event_task = asyncio.create_task(event_iterator.__anext__())
        finally:
            for task in (event_task, receive_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(event_task, receive_task, return_exceptions=True)

    async def _stream_endpoint(self, websocket: WebSocket) -> None:
        if not self._origin_allowed(websocket.headers):
            await websocket.close(code=4403)
            return
        authorized, auth_context = await self._authenticate_headers(websocket.headers)
        if not authorized:
            await websocket.close(code=4401)
            return
        session = self._sessions.get(websocket.path_params["session_id"])
        if session is None:
            await websocket.close(code=4404)
            return
        if not self._principal_owns_session(auth_context, session):
            await websocket.close(code=4403)
            return
        await websocket.accept()
        completed = False
        try:
            message = await self._receive_exec_request(websocket)
            if message is None:
                return
            timeout = self._request_timeout(
                session.timeout if message.get("timeout") is None else message["timeout"]
            )
            async with session.stream(str(message.get("code") or ""), timeout=timeout) as events:
                completed = await self._forward_stream_events(
                    websocket, events, str(message.get("id") or "")
                )
        except SessionBusyError as exc:
            with contextlib.suppress(Exception):
                await websocket.send_text(
                    _wire_text({"type": "error", "error": _error_info("busy", str(exc))})
                )
        except WebSocketDisconnect:
            pass
        except Exception as exc:
            if not completed:
                with contextlib.suppress(Exception):
                    kind = "resource_limit" if isinstance(exc, TimeoutError) else type(exc).__name__
                    await websocket.send_text(
                        _wire_text({"type": "error", "error": _error_info(kind, str(exc))})
                    )
        finally:
            with contextlib.suppress(Exception):
                await websocket.close()

    async def _json_body(self, request: Request) -> dict[str, Any]:
        value = decode_wire(await request.json())
        if not isinstance(value, dict):
            raise ValueError("JSON request body must be an object")
        return dict(value)

    def _request_timeout(self, value: Any) -> float | None:
        requested = None if value is None else float(value)
        if self.max_timeout is not None:
            if requested is not None and requested > self.max_timeout:
                raise TimeoutError(
                    f"Requested timeout {requested} exceeds satellite maximum {self.max_timeout}"
                )
            if requested is None:
                return self.max_timeout
        return requested

    async def _pop_session(self, session_id: str) -> Any | None:
        async with self._session_lock:
            return self._sessions.pop(session_id, None)

    def _origin_allowed(self, headers: Any) -> bool:
        if hasattr(headers, "getlist"):
            origins = [str(value) for value in headers.getlist("origin")]
        else:
            raw = headers.get("origin")
            origins = [] if raw is None else [str(raw)]
        if not origins:
            return True
        if len(origins) > 1:
            return False
        return origins[0] in self.allowed_origins

    async def _authorize_http(
        self, request: Request
    ) -> tuple[JSONResponse | None, Mapping[str, Any] | None]:
        if not self._origin_allowed(request.headers):
            return (
                JSONResponse(
                    {
                        "error": _error_info(
                            "forbidden", "Cross-origin browser requests are not allowed"
                        )
                    },
                    status_code=403,
                ),
                None,
            )
        authorized, context = await self._authenticate_headers(request.headers)
        if authorized:
            return None, context
        return (
            JSONResponse(
                {"error": _error_info("unauthorized", "Bearer authentication required")},
                status_code=401,
                headers={"www-authenticate": "Bearer"},
            ),
            None,
        )

    async def _authenticate_headers(self, headers: Any) -> tuple[bool, Mapping[str, Any] | None]:
        if self.insecure:
            return True, None
        if self.authenticate is not None:
            normalized = {str(k).lower(): str(v) for k, v in headers.items()}
            try:
                result = self.authenticate(normalized)
                if inspect.isawaitable(result):
                    result = await result
            except PermissionError:
                return False, None
            if result is None:
                return False, None
            return True, validate_session_context(result)
        provided = headers.get("authorization")
        expected = f"Bearer {self.auth_token}"
        if not isinstance(provided, str):
            return False, None
        return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")), None

    def _principal_owns_session(self, auth_context: Mapping[str, Any] | None, session: Any) -> bool:
        if self.authenticate is None:
            return True
        return auth_context is not None and dict(session.context) == dict(auth_context)

    @staticmethod
    def _forbidden_response() -> JSONResponse:
        return JSONResponse(
            {"error": _error_info("forbidden", "Authenticated principal does not own session")},
            status_code=403,
        )

    @staticmethod
    def _error_response(exc: Exception) -> JSONResponse:
        kind = (
            "resource_limit"
            if isinstance(exc, TimeoutError)
            else str(getattr(exc, "kind", type(exc).__name__))
        )
        return JSONResponse({"error": _error_info(kind, str(exc))}, status_code=400)


def _wire_text(value: dict[str, Any]) -> str:
    payload = encode_wire(value)
    if isinstance(payload, str):
        return payload
    if isinstance(payload, bytes):
        return payload.decode()
    return json.dumps(payload, separators=(",", ":"))


def _error_info(kind: str, message: str, traceback: str | None = None) -> dict[str, Any]:
    return {"kind": kind, "message": message, "traceback": traceback}
