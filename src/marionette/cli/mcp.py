from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from marionette import CodeRuntime, DenoPyodideExecutor, FileStorage, MarionetteMCPServer, Sandbox
from marionette.redis_storage import RedisStorage
from marionette.tools import load_tool_providers


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    runtime: CodeRuntime | None = None
    try:
        runtime = runtime_from_args(args, parser)
        server = MarionetteMCPServer(runtime)
        if args.transport == "stdio":
            asyncio.run(serve_stdio(server))
        else:
            asyncio.run(serve_http(server, host=args.host, port=args.port, auth_token=args.http_auth_token))
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")
    except Exception as exc:
        parser.exit(1, f"{parser.prog}: error: failed to start Marionette MCP server: {exc}\n")
    finally:
        if runtime is not None:
            close_runtime_resources(runtime)


class ConfigError(ValueError):
    pass


def close_runtime_resources(runtime: CodeRuntime) -> None:
    storage = getattr(runtime, "storage", None)
    close = getattr(storage, "close", None)
    if callable(close):
        close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Expose Marionette as an MCP-style server.")
    parser.add_argument("--base", type=Path, help="Workspace directory with tools/, workflows/, artifacts/, requirements.txt.")
    parser.add_argument("--storage", type=Path, help="File storage directory. Defaults to --base when omitted.")
    parser.add_argument("--tools", type=Path, help="Additional YAML tool definition directory.")
    parser.add_argument("--redis", help="Redis URL for shared storage.")
    parser.add_argument("--redis-prefix", default="marionette", help="Redis key prefix.")
    parser.add_argument("--workspace-id", default="default", help="Workspace identifier for scoped storage.")
    parser.add_argument("--executor", choices=("local", "subprocess", "remote", "deno"), default="local")
    parser.add_argument("--remote-url", help="Existing remote satellite URL.")
    parser.add_argument("--auth-token", help="Bearer token for remote satellite requests.")
    parser.add_argument("--venv", choices=("managed", "existing", "ephemeral", "none"), default="managed")
    parser.add_argument("--python", type=Path, help="Python executable for venv='existing' or local worker.")
    parser.add_argument("--workdir", type=Path, help="Local executor work directory.")
    parser.add_argument("--startup-timeout", type=float, default=30.0)
    parser.add_argument("--timeout", type=float, default=None, help="Default code execution timeout.")
    parser.add_argument("--no-runtime-deps", action="store_true", help="Disable deps.add/remove from interpreted code.")
    parser.add_argument("--sync-deps", action="store_true", help="Run deps.sync() when the runtime starts.")
    parser.add_argument("--sandbox", choices=("locked", "open"), default="locked")
    parser.add_argument("--deno-dir", type=Path, help="Deno cache directory for --executor deno.")
    parser.add_argument("--transport", choices=("stdio", "http"), default="stdio")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP host when --transport http is used.")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port when --transport http is used.")
    parser.add_argument(
        "--http-auth-token",
        default=os.environ.get("MARIONETTE_MCP_AUTH_TOKEN"),
        help="Optional bearer token required for HTTP /rpc, /tools, and /events.",
    )
    return parser


def runtime_from_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> CodeRuntime:
    del parser
    if args.base is None and args.storage is None and args.redis is None and args.remote_url is None:
        raise ConfigError("one of --base, --storage, --redis, or --remote-url is required")
    if args.redis and args.storage:
        raise ConfigError("--redis and --storage are mutually exclusive")
    if args.executor == "remote" and args.remote_url is None:
        raise ConfigError("--executor remote requires --remote-url")
    if args.remote_url is not None and any(value is not None for value in (args.storage, args.redis, args.base, args.tools)):
        raise ConfigError("--storage, --redis, --base, and --tools cannot be used with --remote-url")
    if args.remote_url is not None:
        return CodeRuntime.remote(
            args.remote_url,
            auth_token=args.auth_token,
            timeout=args.timeout,
            sandbox=_sandbox(args.sandbox),
            sync_deps_on_start=args.sync_deps,
        )

    base = (args.base or args.storage or Path.cwd() / ".marionette").expanduser().resolve()
    storage = _storage_from_args(args)
    extra_tools = tuple(load_tool_providers(args.tools)) if args.tools is not None else ()

    if args.executor in {"local", "subprocess"}:
        return CodeRuntime.local(
            base,
            venv=args.venv,
            python=args.python,
            workdir=args.workdir,
            startup_timeout=args.startup_timeout,
            timeout=args.timeout,
            allow_runtime_deps=not args.no_runtime_deps,
            sync_deps_on_start=args.sync_deps,
            workspace_id=args.workspace_id,
            sandbox=_sandbox(args.sandbox),
            tools=extra_tools,
            storage=storage,
        )
    if args.executor == "deno":
        tool_providers = tuple(load_tool_providers(base / "tools")) + extra_tools
        return CodeRuntime(
            executor=DenoPyodideExecutor(deno_dir=args.deno_dir or base / ".deno"),
            sandbox=_sandbox(args.sandbox),
            tools=tool_providers,
            storage=storage
            or FileStorage(
                base,
                workspace_id=args.workspace_id,
                allow_runtime_deps=not args.no_runtime_deps,
                layout="flat" if args.workspace_id == "default" else "workspace",
            ),
            default_timeout=args.timeout,
            sync_deps_on_start=args.sync_deps,
        )
    raise ConfigError(f"unsupported executor: {args.executor}")


def _storage_from_args(args: argparse.Namespace) -> Any | None:
    if args.redis:
        return RedisStorage(url=args.redis, prefix=args.redis_prefix, workspace_id=args.workspace_id)
    if args.storage:
        return FileStorage(
            args.storage,
            workspace_id=args.workspace_id,
            allow_runtime_deps=not args.no_runtime_deps,
            layout="flat" if args.workspace_id == "default" else "workspace",
        )
    return None


def _sandbox(name: str) -> Sandbox:
    if name == "open":
        return Sandbox(files="allow", network="allow", commands="allow")
    return Sandbox.locked()


async def serve_stdio(server: MarionetteMCPServer) -> None:
    async with server:
        while True:
            line = await asyncio.to_thread(sys.stdin.readline)
            if line == "":
                return
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                response = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Malformed JSON input: {exc.msg}"},
                }
                should_stop = False
            else:
                response, should_stop = await handle_jsonrpc(server, payload)
            if response is not None:
                sys.stdout.write(json.dumps(response, separators=(",", ":")) + "\n")
                sys.stdout.flush()
            if should_stop:
                return


async def serve_http(server: MarionetteMCPServer, *, host: str, port: int, auth_token: str | None = None) -> None:
    async with server:
        httpd = _http_server(server, host=host, port=port, loop=asyncio.get_running_loop(), auth_token=auth_token)
        try:
            await asyncio.to_thread(httpd.serve_forever)
        finally:
            httpd.server_close()


async def handle_jsonrpc(server: MarionetteMCPServer, payload: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
    request_id = payload.get("id")
    method = str(payload.get("method") or "")
    params = dict(payload.get("params") or {})
    try:
        result, should_stop = await dispatch(server, method, params)
        if request_id is None:
            return None, should_stop
        return {"jsonrpc": "2.0", "id": request_id, "result": result}, should_stop
    except Exception as exc:
        if request_id is None:
            return None, False
        return (
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32000, "message": str(exc), "data": {"kind": type(exc).__name__}},
            },
            False,
        )


async def dispatch(server: MarionetteMCPServer, method: str, params: dict[str, Any]) -> tuple[Any, bool]:
    if method == "initialize":
        return (
            {
                "protocolVersion": "2024-11-05",
                "serverInfo": {"name": "marionette", "version": "0.1.0"},
                "capabilities": {"tools": {}, "resources": {}, "prompts": {}},
            },
            False,
        )
    if method == "tools/list":
        return {"tools": [_mcp_tool(tool) for tool in await server.list_tools()]}, False
    if method == "tools/call":
        result = await server.call_tool(str(params["name"]), dict(params.get("arguments") or {}))
        return _mcp_call_tool_result(result), False
    if method == "resources/list":
        return {"resources": []}, False
    if method == "prompts/list":
        return {"prompts": []}, False
    if method == "shutdown":
        return {"ok": True}, True
    raise LookupError(f"Unsupported MCP method: {method}")


def _mcp_tool(tool: dict[str, Any]) -> dict[str, Any]:
    converted = dict(tool)
    if "input_schema" in converted:
        converted["inputSchema"] = converted.pop("input_schema")
    return converted


def _mcp_call_tool_result(result: dict[str, Any]) -> dict[str, Any]:
    is_error = result.get("status") == "error"
    text = _mcp_tool_result_text(result)
    return {
        "content": [{"type": "text", "text": text}],
        "structuredContent": result,
        "isError": is_error,
    }


def _mcp_tool_result_text(result: dict[str, Any]) -> str:
    if result.get("status") == "error":
        error = dict(result.get("error") or {})
        message = str(error.get("message") or "Marionette tool call failed")
        kind = str(error.get("kind") or "error")
        return f"{kind}: {message}"
    return json.dumps(result, separators=(",", ":"), sort_keys=True)


def _http_server(
    server: MarionetteMCPServer,
    *,
    host: str,
    port: int,
    loop: asyncio.AbstractEventLoop,
    auth_token: str | None = None,
) -> ThreadingHTTPServer:
    def run_on_server_loop(coro: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, loop).result()

    class Handler(BaseHTTPRequestHandler):
        def setup(self) -> None:
            super().setup()
            self.connection.settimeout(10)

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send_json({"status": "ok"})
                return
            if self.path == "/tools":
                if not self._authorized():
                    self._send_unauthorized()
                    return
                tools = run_on_server_loop(server.list_tools())
                self._send_json({"tools": [_mcp_tool(tool) for tool in tools]})
                return
            if self.path == "/events":
                if not self._authorized():
                    self._send_unauthorized()
                    return
                self._send_sse(
                    "ready",
                    {
                        "status": "ok",
                        "session_id": getattr(server.runtime, "session_id", None),
                        "protocolVersion": "2024-11-05",
                    },
                )
                return
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()

        def do_POST(self) -> None:
            if self.path != "/rpc":
                self.send_response(HTTPStatus.NOT_FOUND)
                self.end_headers()
                return
            if not self._authorized():
                self._send_unauthorized()
                return
            try:
                length = int(self.headers.get("content-length") or "0")
                body = self.rfile.read(length)
                text = body.decode()
                payload = json.loads(text or "{}")
            except json.JSONDecodeError as exc:
                self._send_json(
                    {"error": {"kind": "bad_request", "message": f"Malformed JSON request body: {exc.msg}"}},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return
            except UnicodeDecodeError as exc:
                self._send_json(
                    {"error": {"kind": "bad_request", "message": f"Invalid UTF-8 in request body: {exc.reason}"}},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return
            except ValueError:
                self._send_json(
                    {"error": {"kind": "bad_request", "message": "Invalid Content-Length header"}},
                    status=HTTPStatus.BAD_REQUEST,
                )
                return
            response, should_stop = run_on_server_loop(handle_jsonrpc(server, payload))
            self._send_json(response or {"ok": True})
            if should_stop:
                threading.Thread(target=self.server.shutdown, daemon=True).start()

        def log_message(self, format: str, *args: Any) -> None:
            del format, args

        def _send_json(self, payload: dict[str, Any], *, status: HTTPStatus = HTTPStatus.OK) -> None:
            data = json.dumps(payload, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _send_sse(self, event: str, payload: dict[str, Any]) -> None:
            data = f"event: {event}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n".encode()
            self.send_response(HTTPStatus.OK)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _authorized(self) -> bool:
            if auth_token is None:
                return True
            return self.headers.get("authorization") == f"Bearer {auth_token}"

        def _send_unauthorized(self) -> None:
            data = json.dumps(
                {"error": {"kind": "unauthorized", "message": "Bearer authentication required"}},
                separators=(",", ":"),
            ).encode()
            self.send_response(HTTPStatus.UNAUTHORIZED)
            self.send_header("www-authenticate", "Bearer")
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return ThreadingHTTPServer((host, port), Handler)


if __name__ == "__main__":
    main()
