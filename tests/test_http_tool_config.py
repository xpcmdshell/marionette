from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from marionette import LocalPython, Runtime, ToolConfig
from marionette.tools import load_tool_providers


@pytest.mark.asyncio
async def test_yaml_http_config_routes_auth_and_explicit_parameter_locations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = _HTTPConfigServer()
    try:
        tools_path = tmp_path / "tools"
        tools_path.mkdir()
        monkeypatch.setenv("MARIONETTE_HTTP_TEST_TOKEN", "configured-http-secret")
        (tools_path / "github.yaml").write_text(
            f"""
name: github
type: http
description: GitHub-like HTTP API
base_url: {server.url}
auth:
  type: bearer
  env: MARIONETTE_HTTP_TEST_TOKEN
headers:
  Accept: application/json
endpoints:
  list_issues:
    description: List repository issues
    method: GET
    path: /repos/{{owner}}/{{repo}}/issues
    params:
      owner: {{in: path}}
      repo: {{in: path}}
      state:
        in: query
        default: open
      trace:
        in: header
        header: x-trace-id
        required: false
  create_issue:
    description: Create an issue
    method: POST
    path: /repos/{{owner}}/{{repo}}/issues
    params:
      owner: {{in: path}}
      repo: {{in: path}}
      title: {{in: body}}
      labels:
        in: body
        default: []
""".strip()
        )

        runtime = Runtime(tools=ToolConfig.directory(tools_path))

        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                result = await session.run(
                    """
callables = await tools.github.list()
issues = await tools.github.list_issues(owner="xpcmdshell", repo="marionette", trace="abc-123")
created = await tools.github.create_issue(owner="xpcmdshell", repo="marionette", title="Bug")
{"callables": callables, "issues": issues, "created": created}
""",
                    timeout=20.0,
                )

        assert result.status == "ok"
        assert result.value["callables"] == [
            {
                "name": "list_issues",
                "description": "List repository issues",
                "parameters": ["owner", "repo", "state", "trace"],
                "required": ["owner", "repo"],
                "tags": ["http"],
            },
            {
                "name": "create_issue",
                "description": "Create an issue",
                "parameters": ["owner", "repo", "title", "labels"],
                "required": ["owner", "repo", "title"],
                "tags": ["http"],
            },
        ]
        assert result.value["issues"] == {
            "method": "GET",
            "path": "/repos/xpcmdshell/marionette/issues",
            "query": {"state": ["open"]},
            "headers": {
                "accept": "application/json",
                "authorization": "Bearer configured-http-secret",
                "x-trace-id": "abc-123",
            },
        }
        assert result.value["created"] == {
            "method": "POST",
            "path": "/repos/xpcmdshell/marionette/issues",
            "body": {"title": "Bug", "labels": []},
            "headers": {
                "accept": "application/json",
                "authorization": "Bearer configured-http-secret",
            },
        }
    finally:
        server.close()


@pytest.mark.asyncio
async def test_yaml_http_config_normalizes_error_status_with_body(tmp_path: Path) -> None:
    server = _HTTPConfigServer()
    try:
        tools_path = tmp_path / "tools"
        tools_path.mkdir()
        (tools_path / "api.yaml").write_text(
            f"""
name: api
type: http
base_url: {server.url}
endpoints:
  teapot:
    method: GET
    path: /teapot
    params: {{}}
""".strip()
        )
        runtime = Runtime(tools=ToolConfig.directory(tools_path))

        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                result = await session.run("await tools.api.teapot()", timeout=20.0)

        assert result.status == "error"
        assert "HTTP tool api.teapot failed with status 418" in result.error.message
        assert "short and stout" in result.error.message
    finally:
        server.close()


def test_yaml_http_config_reports_missing_bearer_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    monkeypatch.delenv("MARIONETTE_HTTP_REALLY_MISSING_TOKEN", raising=False)
    (tools_path / "api.yaml").write_text(
        """
name: api
type: http
base_url: http://127.0.0.1
auth:
  type: bearer
  env: MARIONETTE_HTTP_REALLY_MISSING_TOKEN
endpoints:
  ok:
    path: /ok
""".strip()
    )

    with pytest.raises(ValueError, match="MARIONETTE_HTTP_REALLY_MISSING_TOKEN"):
        load_tool_providers(tools_path)


class _HTTPConfigServer:
    def __init__(self) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _HTTPConfigHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        host, port = self._server.server_address
        self.url = f"http://{host}:{port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class _HTTPConfigHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        if parsed.path == "/teapot":
            self._send_json({"error": "short and stout"}, status=418)
            return
        self._send_json(
            {
                "method": "GET",
                "path": parsed.path,
                "query": parse_qs(parsed.query),
                "headers": _selected_headers(self.headers),
            }
        )

    def do_POST(self) -> None:
        parsed = urlsplit(self.path)
        length = int(self.headers.get("content-length") or "0")
        body = json.loads(self.rfile.read(length).decode() or "{}")
        self._send_json(
            {
                "method": "POST",
                "path": parsed.path,
                "body": body,
                "headers": _selected_headers(self.headers),
            }
        )

    def _send_json(self, payload: dict[str, Any], *, status: int = 200) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        return


def _selected_headers(headers: Any) -> dict[str, str]:
    selected = {}
    for name in ("accept", "authorization", "x-trace-id"):
        value = headers.get(name)
        if value is not None:
            selected[name] = value
    return selected
