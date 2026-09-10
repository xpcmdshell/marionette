from __future__ import annotations

import asyncio
import json
import os
import platform
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from uuid import uuid4

from marionette import (
    AuditLog,
    CLICommand,
    CLIToolProvider,
    HTTPEndpoint,
    HTTPToolProvider,
    MCPToolProvider,
    PolicyDecision,
    PythonToolProvider,
    ToolContext,
    ToolRequest,
    policy_middleware,
)
from marionette.tools import ToolRegistry


class _HTTPTools(HTTPToolProvider):
    def __init__(self, identity: str) -> None:
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                body = json.dumps({"identity": identity, "system": platform.system()}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_arguments: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        super().__init__(
            namespace="http",
            base_url=f"http://127.0.0.1:{self.server.server_port}",
            endpoints=[HTTPEndpoint(name="identity", method="GET", path="/")],
        )

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            await asyncio.to_thread(self.server.shutdown)
            self.server.server_close()
            self.thread.join()


def create_tools() -> ToolRegistry:
    identity = uuid4().hex
    http = _HTTPTools(identity)
    released = asyncio.Event()
    entered: list[str] = []
    cancelled: list[str] = []

    def info() -> dict[str, Any]:
        return {
            "identity": identity,
            "system": platform.system(),
            "python": sys.executable,
            "cwd": str(Path.cwd()),
            "http_url": http.base_url,
            "explicit_env": os.environ.get("MARIONETTE_TEST_GUEST_VALUE"),
            "caller_env": os.environ.get("MARIONETTE_TEST_CALLER_SECRET"),
            "entered": list(entered),
            "cancelled": list(cancelled),
        }

    def network() -> bool:
        try:
            with socket.create_connection(("1.1.1.1", 443), timeout=1):
                return True
        except OSError:
            return False

    async def reverse(text: str) -> str:
        await asyncio.sleep(0)
        return text[::-1]

    async def wait(label: str) -> str:
        entered.append(label)
        try:
            await released.wait()
            return label
        finally:
            cancelled.append(label)

    def release() -> None:
        released.set()

    def read(path: str) -> str:
        return Path(path).read_text()

    def write(path: str, content: str) -> str:
        Path(path).write_text(content)
        return content

    def exists(path: str) -> bool:
        return Path(path).exists()

    def exchange(value: Any) -> dict[str, Any]:
        return {"value": value, "buffer": memoryview(b"wxyz")[::2]}

    def noisy() -> bytes:
        print("native tool stdout", flush=True)
        os.write(1, b"\x00\xff\n")
        os.write(2, b"native tool stderr\n")
        return bytes(range(256)) * 4096

    def unsupported(kind: str) -> Any:
        if kind == "cycle":
            value: list[Any] = []
            value.append(value)
            return value
        return object()

    def forbidden() -> str:
        Path("forbidden-was-called").write_text("called")
        return "secret"

    def fail() -> None:
        raise ValueError("backend tool failure")

    def policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        if request.name == "native.forbidden":
            return PolicyDecision.deny(rule_id="deny-secret", reason="not permitted")
        return PolicyDecision.allow(rule_id="allow", reason="permitted")

    return ToolRegistry(
        [
            PythonToolProvider(
                namespace="native",
                functions={
                    "info": info,
                    "network": network,
                    "reverse": reverse,
                    "wait": wait,
                    "release": release,
                    "read": read,
                    "write": write,
                    "exists": exists,
                    "exchange": exchange,
                    "noisy": noisy,
                    "unsupported": unsupported,
                    "forbidden": forbidden,
                    "fail": fail,
                },
            ),
            CLIToolProvider(
                namespace="cli",
                commands={
                    "identity": CLICommand(
                        argv=[
                            "python",
                            "-c",
                            "import json, platform; print(json.dumps({'system': platform.system()}))",
                        ]
                    ),
                },
            ),
            http,
            MCPToolProvider.stdio("mcp", "python", ["-u", "stdio_tools.py"]),
        ],
        [policy_middleware(policy, audit_log=AuditLog())],
    )
