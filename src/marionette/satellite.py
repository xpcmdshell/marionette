from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from marionette.agent_tool import serialize_run_result
from marionette.results import ErrorInfo, RunResult
from marionette.runtime import CodeRuntime


@dataclass(slots=True)
class SatelliteServer:
    runtime_factory: Callable[[str], CodeRuntime]
    auth_token: str | None = None
    host: str = "127.0.0.1"
    port: int = 0
    max_timeout: float | None = None
    health_metadata: dict[str, Any] = field(default_factory=dict)
    _server: ThreadingHTTPServer | None = field(default=None, init=False)
    _thread: threading.Thread | None = field(default=None, init=False)
    _sessions: dict[str, CodeRuntime] = field(default_factory=dict, init=False)
    _loop: asyncio.AbstractEventLoop | None = field(default=None, init=False)
    _session_lock: asyncio.Lock | None = field(default=None, init=False)

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("Satellite server is not started")
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    async def start(self) -> None:
        if self._server is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._session_lock = asyncio.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                owner._handle(self, "GET")

            def do_POST(self) -> None:
                owner._handle(self, "POST")

            def do_DELETE(self) -> None:
                owner._handle(self, "DELETE")

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = ThreadingHTTPServer((self.host, self.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    async def close(self) -> None:
        for runtime in list(self._sessions.values()):
            await runtime.close()
        self._sessions.clear()
        if self._server is not None:
            await asyncio.to_thread(self._server.shutdown)
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def _handle(self, handler: BaseHTTPRequestHandler, method: str) -> None:
        if method == "GET" and handler.path == "/health":
            self._send(handler, HTTPStatus.OK, self._health())
            return
        if not self._authorized(handler):
            self._send(handler, HTTPStatus.UNAUTHORIZED, {"message": "Unauthorized"})
            return
        try:
            body = self._read_body(handler)
            if method == "POST" and handler.path == "/sessions":
                session_id = str(body.get("session_id") or "")
                self._run(self._open_session(session_id))
                self._send(handler, HTTPStatus.OK, {"session_id": session_id})
                return
            if handler.path.startswith("/sessions/"):
                session_id = handler.path.removeprefix("/sessions/").split("/", 1)[0]
                if method == "POST" and handler.path.endswith("/run"):
                    result = self._run(self._run_code(session_id, str(body.get("code") or ""), body.get("timeout")))
                    self._send(handler, HTTPStatus.OK, result)
                    return
                if method == "DELETE":
                    self._run(self._close_session(session_id))
                    self._send(handler, HTTPStatus.OK, {"closed": True})
                    return
            self._send(handler, HTTPStatus.NOT_FOUND, {"message": f"Unknown endpoint: {handler.path}"})
        except Exception as exc:
            self._send(handler, HTTPStatus.BAD_REQUEST, {"message": str(exc), "kind": type(exc).__name__})

    def _health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "auth": "bearer-token" if self.auth_token is not None else "none",
            "sessions": len(self._sessions),
            "max_timeout": self.max_timeout,
            **self.health_metadata,
        }

    async def _open_session(self, session_id: str) -> None:
        if not session_id:
            raise ValueError("session_id is required")
        if self._session_lock is None:
            raise RuntimeError("Satellite server session lock is not initialized")
        async with self._session_lock:
            if session_id in self._sessions:
                return
            runtime = self.runtime_factory(session_id)
            try:
                await runtime.start()
            except Exception:
                await runtime.close()
                raise
            self._sessions[session_id] = runtime

    async def _close_session(self, session_id: str) -> None:
        if self._session_lock is None:
            raise RuntimeError("Satellite server session lock is not initialized")
        async with self._session_lock:
            runtime = self._sessions.pop(session_id, None)
        if runtime is not None:
            await runtime.close()

    async def _run_code(self, session_id: str, code: str, timeout: Any) -> dict[str, Any]:
        runtime = self._sessions.get(session_id)
        if runtime is None:
            raise LookupError(f"Session not found: {session_id}")
        requested_timeout = None if timeout is None else float(timeout)
        if self.max_timeout is not None and requested_timeout is not None and requested_timeout > self.max_timeout:
            return serialize_run_result(
                RunResult(
                    status="error",
                    error=ErrorInfo(
                        kind="resource_limit",
                        message=f"Requested timeout {requested_timeout} exceeds satellite maximum {self.max_timeout}",
                    ),
                )
            )
        return serialize_run_result(await runtime.run(code, timeout=requested_timeout))

    def _run(self, coroutine: Any) -> Any:
        if self._loop is None:
            raise RuntimeError("Satellite server loop is not initialized")
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result()

    def _authorized(self, handler: BaseHTTPRequestHandler) -> bool:
        if self.auth_token is None:
            return True
        return handler.headers.get("authorization") == f"Bearer {self.auth_token}"

    def _read_body(self, handler: BaseHTTPRequestHandler) -> dict[str, Any]:
        length = int(handler.headers.get("content-length") or "0")
        if length == 0:
            return {}
        return dict(json.loads(handler.rfile.read(length).decode()))

    def _send(self, handler: BaseHTTPRequestHandler, status: HTTPStatus, payload: dict[str, Any]) -> None:
        data = json.dumps(payload).encode()
        handler.send_response(status.value)
        handler.send_header("content-type", "application/json")
        handler.send_header("content-length", str(len(data)))
        handler.end_headers()
        handler.wfile.write(data)
