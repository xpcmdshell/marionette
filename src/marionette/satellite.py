from __future__ import annotations

import asyncio
import contextlib
import hmac
import inspect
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

from marionette._websocket import receive_packet, send_packet
from marionette.boundary import validate_session_context
from marionette.executors.base import Executor, WorkerConnection
from marionette.guest import decode_wire, encode_wire
from marionette.runtime import Runtime
from marionette.session import Session, SessionBusyError
from marionette.wire import FrameDecoder, decode_message, encode_message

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
    _sessions: dict[str, Session] = field(default_factory=dict, init=False, repr=False)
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
        server = self._uvicorn
        if server is not None:
            server.should_exit = True
        sessions = list(self._sessions.values())
        self._sessions.clear()
        workers = tuple(self._workers.values())
        results = await asyncio.gather(
            *(session.close() for session in sessions),
            *(worker.close() for worker in workers),
            return_exceptions=True,
        )
        task = self._serve_task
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
            WebSocketRoute("/sessions", self._session_endpoint),
            Route("/sessions/{session_id}", self._delete_session_endpoint, methods=["DELETE"]),
            Route("/sessions/{session_id}/cancel", self._cancel_endpoint, methods=["POST"]),
            WebSocketRoute("/worker", self._worker_endpoint),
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
        self._sessions.pop(session_id, None)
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
                packet = await receive_packet(websocket.receive_bytes, decoder)
                await connection.send(packet)
                del packet

        async def from_worker() -> None:
            while True:
                packet = await connection.receive()
                await send_packet(websocket.send_bytes, packet)
                del packet

        tasks = {asyncio.create_task(to_worker()), asyncio.create_task(from_worker())}
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _session_endpoint(self, websocket: WebSocket) -> None:
        if not self._origin_allowed(websocket.headers):
            await websocket.close(code=4403)
            return
        authorized, principal = await self._authenticate_headers(websocket.headers)
        if not authorized:
            await websocket.close(code=4401)
            return
        await websocket.accept()
        decoder = FrameDecoder()
        session = None
        try:
            opening = decode_message(await receive_packet(websocket.receive_bytes, decoder))
            if opening["type"] != "open":
                raise ValueError("Expected a session open request")
            if self._uvicorn is not None and self._uvicorn.should_exit:
                raise RuntimeError("Satellite is shutting down")
            session = self.runtime.session(
                executor=self.executor_factory(),
                timeout=self._request_timeout(opening.get("timeout")),
                sync_deps=bool(opening["sync_deps"]),
                context=principal if principal is not None else opening.get("context"),
            )
            # Register before provisioning so shutdown owns even an unfinished acquisition.
            self._sessions[session.id] = session
            await self._serve_session(websocket, decoder, session)
        except WebSocketDisconnect:
            pass
        except Exception as exc:
            if session is None:
                with contextlib.suppress(WebSocketDisconnect):
                    await send_packet(websocket.send_bytes, _error_packet("open", exc))
            else:
                logger.exception("Hosted session failed")
        finally:
            try:
                if session is not None:
                    await session.close()
                    self._sessions.pop(session.id, None)
            finally:
                with contextlib.suppress(WebSocketDisconnect, RuntimeError):
                    await websocket.close()

    async def _serve_session(
        self, websocket: WebSocket, decoder: FrameDecoder, session: Session
    ) -> None:
        # A single reader watches the owner even while startup or execution is blocked.
        # The protocol is sequential: one request, then one complete response stream.
        async def start() -> bytes:
            try:
                await session.start()
            except Exception as exc:
                return _error_packet("open", exc)
            return encode_message(
                {
                    "type": "ready",
                    "id": "open",
                    "session_id": session.id,
                    "namespaces": sorted(session.namespaces),
                }
            )

        async def respond(operation: asyncio.Task[bytes], incoming: asyncio.Task[bytes]) -> None:
            try:
                await asyncio.wait((incoming, operation), return_when=asyncio.FIRST_COMPLETED)
                if incoming.done():
                    incoming.result()  # Propagate disconnect before cancelling the operation.
                    raise ValueError("Session already has a request in progress")
                # Only signal completion once the stream has released the interpreter.
                await send_packet(websocket.send_bytes, operation.result())
            finally:
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)

        response = start()
        while True:
            incoming = asyncio.create_task(receive_packet(websocket.receive_bytes, decoder))
            try:
                await respond(asyncio.create_task(response), incoming)
                if not session.is_running:
                    return
                request = decode_message(await incoming)
            finally:
                incoming.cancel()
                await asyncio.gather(incoming, return_exceptions=True)
            if request["type"] != "exec":
                raise ValueError("Expected an execution request")
            response = self._execute(websocket, session, request)
            del request

    async def _execute(
        self, websocket: WebSocket, session: Session, request: dict[str, Any]
    ) -> bytes:
        request_id = request["id"]
        if self.authenticate is not None:
            authorized, principal = await self._authenticate_headers(websocket.headers)
            if not authorized or not self._principal_owns_session(principal, session):
                await session.close()
                return _error_packet(
                    request_id, PermissionError("Authenticated principal does not own session")
                )
        try:
            requested = request.get("timeout")
            timeout = self._request_timeout(session.timeout if requested is None else requested)
        except (ValueError, TypeError, TimeoutError) as exc:
            return _error_packet(request_id, exc)
        try:
            async with session.stream(request["code"], timeout=timeout) as events:
                async for event in events:
                    packet = encode_message(
                        {
                            "type": "event",
                            "id": request_id,
                            "kind": event.kind,
                            "data": event.data,
                            "timestamp": event.timestamp,
                        }
                    )
                    if event.kind == "run.completed":
                        return packet
                    await send_packet(websocket.send_bytes, packet)
        except (ValueError, SessionBusyError) as exc:
            return _error_packet(request_id, exc)
        raise RuntimeError("Execution ended without a completion event")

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
        return JSONResponse({"error": _exception_info(exc)}, status_code=400)


def _error_packet(request_id: str, exc: Exception) -> bytes:
    return encode_message({"type": "error", "id": request_id, "error": _exception_info(exc)})


def _exception_info(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, TimeoutError):
        return _error_info("resource_limit", str(exc))
    if isinstance(exc, SessionBusyError):
        return _error_info("busy", str(exc))
    return _error_info(str(getattr(exc, "kind", type(exc).__name__)), str(exc))


def _error_info(kind: str, message: str, traceback: str | None = None) -> dict[str, Any]:
    return {"kind": kind, "message": message, "traceback": traceback}
