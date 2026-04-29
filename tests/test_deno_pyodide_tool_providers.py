from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    CLICommand,
    CLIToolProvider,
    CodeRuntime,
    DenoPyodideExecutor,
    HTTPEndpoint,
    HTTPToolProvider,
    MCPToolProvider,
    Sandbox,
    load_tool_providers,
)


@pytest.mark.asyncio
async def test_interpreted_python_can_call_cli_http_and_mcp_tools_with_discovery(tmp_path: Path) -> None:
    script = tmp_path / "echo_tool.py"
    script.write_text(
        """
import argparse
parser = argparse.ArgumentParser()
parser.add_argument("--text", required=True)
args = parser.parse_args()
print("CLI:" + args.text.upper())
""".strip()
    )

    server = _JsonServer()
    try:
        runtime = CodeRuntime(
            executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
            sandbox=Sandbox.locked(),
            tools=[
                CLIToolProvider(
                    namespace="shell",
                    description="Shell command tools",
                    commands={
                        "echo": CLICommand(
                            argv=[sys.executable, str(script)],
                            description="Echo text through a CLI command",
                            parameters=("text",),
                            tags=("cli", "text"),
                        )
                    },
                ),
                HTTPToolProvider(
                    namespace="api",
                    description="HTTP API tools",
                    base_url=server.url,
                    endpoints=[
                        HTTPEndpoint(
                            name="get_user",
                            method="GET",
                            path="/users/{user_id}",
                            description="Fetch a user over HTTP",
                            parameters=("user_id",),
                            tags=("http", "users"),
                        )
                    ],
                ),
                MCPToolProvider(
                    namespace="clock",
                    description="Clock MCP tools",
                    session=FakeMCPSession(),
                ),
            ],
        )

        async with runtime:
            result = await runtime.run(
                '''
all_tools = await tools.list()
http_matches = await tools.search("HTTP users", limit=5)
shell_callables = await tools.shell.list()
api_callables = await tools.api.list()
clock_callables = await tools.clock.list()

cli_value = await tools.shell.echo(text="hello")
http_value = await tools.api.get_user(user_id="42", query_params={"verbose": "true"})
http_default = await tools.api.get_user(user_id="7")
mcp_value = await tools.clock.now(zone="UTC")
escape_value = await tools.call("shell.echo", {"text": "escape"})

{
    "all_names": [tool["name"] for tool in all_tools],
    "http_matches": [tool["name"] for tool in http_matches],
    "shell_callables": [callable["name"] for callable in shell_callables],
    "api_callables": [callable["name"] for callable in api_callables],
    "clock_callables": [callable["name"] for callable in clock_callables],
    "cli_value": cli_value,
    "http_value": http_value,
    "http_default": http_default,
    "mcp_value": mcp_value,
    "escape_value": escape_value,
}
''',
                timeout=120.0,
            )
    finally:
        server.close()

    assert result.status == "ok"
    assert result.value == {
        "all_names": ["api", "clock", "shell"],
        "http_matches": ["api"],
        "shell_callables": ["echo"],
        "api_callables": ["get_user"],
        "clock_callables": ["now"],
        "cli_value": "CLI:HELLO",
        "http_value": {
            "method": "GET",
            "path": "/users/42",
            "query": {"verbose": ["true"]},
        },
        "http_default": {
            "method": "GET",
            "path": "/users/7",
            "query": {},
        },
        "mcp_value": {"tool": "now", "arguments": {"zone": "UTC"}, "time": "12:00"},
        "escape_value": "CLI:ESCAPE",
    }


@pytest.mark.asyncio
async def test_yaml_cli_tool_definitions_load_recipes_and_discovery(tmp_path: Path) -> None:
    script = tmp_path / "text_tool.py"
    script.write_text(
        """
import argparse
parser = argparse.ArgumentParser()
parser.add_argument("--text", required=True)
parser.add_argument("--prefix", default="")
args = parser.parse_args()
print(args.prefix + args.text.upper())
""".strip()
    )
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    (tools_path / "text.yaml").write_text(
        f"""
name: text
type: cli
description: Text transformations from YAML
command:
  - {json.dumps(sys.executable)}
  - {json.dumps(str(script))}
schema:
  options:
    text:
      type: string
      description: Text to transform
    prefix:
      type: string
      description: Prefix for the output
recipes:
  upper:
    description: Uppercase text with a configured prefix
    preset:
      prefix: "YAML:"
    params:
      text: {{}}
""".strip()
    )

    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        tools=load_tool_providers(tools_path),
    )

    async with runtime:
        result = await runtime.run(
            '''
recipes = await tools.text.list()
matches = await tools.search("transformations prefix", limit=3)
value = await tools.text.upper(text="hello")

{
    "recipes": recipes,
    "matches": [tool["name"] for tool in matches],
    "value": value,
}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value["recipes"] == [
        {
            "name": "upper",
            "description": "Uppercase text with a configured prefix",
            "parameters": ["text"],
            "required": ["text"],
            "tags": ["cli", "yaml"],
        }
    ]
    assert result.value["matches"] == ["text"]
    assert result.value["value"] == "YAML:HELLO"


class FakeMCPSession:
    async def list_tools(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "now",
                "description": "Return the current time",
                "input_schema": {
                    "type": "object",
                    "properties": {"zone": {"type": "string"}},
                    "required": ["zone"],
                },
                "tags": ["mcp", "time"],
            }
        ]

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        return {"tool": name, "arguments": arguments, "time": "12:00"}


class _JsonServer:
    def __init__(self) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _JsonHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        host, port = self._server.server_address
        self.url = f"http://{host}:{port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class _JsonHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        from urllib.parse import parse_qs, urlsplit

        parsed = urlsplit(self.path)
        payload = {
            "method": "GET",
            "path": parsed.path,
            "query": parse_qs(parsed.query),
        }
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        return
