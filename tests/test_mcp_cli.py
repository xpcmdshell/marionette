from __future__ import annotations

import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest


def write_workspace(base: Path) -> None:
    (base / "tools").mkdir(parents=True)
    (base / "workflows").mkdir(parents=True)
    (base / "requirements.txt").write_text("packaging\n")
    (base / "tools" / "text.yaml").write_text(
        f"""
name: text
description: Text utilities exposed through the MCP CLI
command:
  - {sys.executable}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug
    params:
      text: {{}}
""".lstrip()
    )
    (base / "workflows" / "format_report.py").write_text(
        '''"""Format a report name."""

async def run(slug: str) -> str:
    return f"report:{slug}"
'''
    )


def request(process: subprocess.Popen[str], request_id: int, method: str, params: dict[str, Any] | None = None) -> Any:
    assert process.stdin is not None
    assert process.stdout is not None
    process.stdin.write(json.dumps({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}}) + "\n")
    process.stdin.flush()
    line = process.stdout.readline()
    if not line:
        stderr = process.stderr.read() if process.stderr is not None else ""
        raise AssertionError(f"MCP CLI exited before response to {method}. stderr:\n{stderr}")
    payload = json.loads(line)
    assert payload["id"] == request_id
    assert "error" not in payload, payload
    return payload["result"]


def test_marionette_mcp_stdio_command_uses_base_workspace_and_persists_state(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--venv",
            "none",
            "--no-runtime-deps",
            "--timeout",
            "30",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        initialized = request(process, 1, "initialize")
        listed = request(process, 2, "tools/list")
        run = request(
            process,
            3,
            "tools/call",
            {
                "name": "run_code",
                "arguments": {
                    "code": '''
slug = await tools.text.slugify(text="MCP CLI Report")
formatted = await workflows.format_report(slug=slug)
await artifacts.save("reports/summary.json", {"slug": slug, "formatted": formatted})
{"slug": slug, "formatted": formatted, "deps": await deps.list()}
'''
                },
            },
        )
        artifacts = request(process, 4, "tools/call", {"name": "list_artifacts", "arguments": {}})
        deps = request(process, 5, "tools/call", {"name": "list_deps", "arguments": {}})
        denied_dep = request(process, 6, "tools/call", {"name": "add_dep", "arguments": {"package": "attrs"}})
        shutdown = request(process, 7, "shutdown")

        assert initialized["serverInfo"]["name"] == "marionette"
        assert {tool["name"] for tool in listed["tools"]} >= {"run_code", "list_tools", "list_workflows"}
        assert run["structuredContent"]["status"] == "ok"
        assert run["structuredContent"]["value"] == {
            "slug": "mcp-cli-report",
            "formatted": "report:mcp-cli-report",
            "deps": ["packaging"],
        }
        assert json.loads(run["content"][0]["text"])["value"]["formatted"] == "report:mcp-cli-report"
        assert artifacts["structuredContent"]["value"][0]["name"] == "reports/summary.json"
        assert deps["structuredContent"]["value"] == ["packaging"]
        assert denied_dep["isError"] is True
        assert denied_dep["structuredContent"]["status"] == "error"
        assert denied_dep["structuredContent"]["error"]["kind"] == "RuntimeDependenciesDisabledError"
        assert shutdown == {"ok": True}
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)

    assert json.loads((base / "artifacts" / "reports" / "summary.json").read_text()) == {
        "slug": "mcp-cli-report",
        "formatted": "report:mcp-cli-report",
    }


def test_marionette_mcp_http_transport_exposes_health_and_rpc(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--venv",
            "none",
            "--transport",
            "http",
            "--port",
            str(port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert wait_for_json(f"http://127.0.0.1:{port}/health") == {"status": "ok"}
        listed = post_json(
            f"http://127.0.0.1:{port}/rpc",
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        run = post_json(
            f"http://127.0.0.1:{port}/rpc",
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "run_code",
                    "arguments": {"code": 'await workflows.format_report(slug="http")'},
                },
            },
        )

        assert listed["result"]["tools"][0]["name"] == "run_code"
        assert run["result"]["structuredContent"]["status"] == "ok"
        assert run["result"]["structuredContent"]["value"] == "report:http"
        assert json.loads(run["result"]["content"][0]["text"])["value"] == "report:http"
        shutdown = post_json(
            f"http://127.0.0.1:{port}/rpc",
            {"jsonrpc": "2.0", "id": 3, "method": "shutdown", "params": {}},
        )
        assert shutdown["result"] == {"ok": True}
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_marionette_mcp_http_transport_returns_bad_request_for_malformed_json(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--venv",
            "none",
            "--transport",
            "http",
            "--port",
            str(port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for_json(f"http://127.0.0.1:{port}/health")
        malformed = Request(
            f"http://127.0.0.1:{port}/rpc",
            data=b"{not json",
            headers={"content-type": "application/json"},
            method="POST",
        )
        try:
            urlopen(malformed, timeout=10)
        except HTTPError as exc:
            body = json.loads(exc.read().decode())
            assert exc.code == 400
            assert body["error"]["kind"] == "bad_request"
            assert "Malformed JSON" in body["error"]["message"]
        else:
            raise AssertionError("malformed JSON unexpectedly succeeded")

        invalid_utf8 = Request(
            f"http://127.0.0.1:{port}/rpc",
            data=b"\xff",
            headers={"content-type": "application/json"},
            method="POST",
        )
        try:
            urlopen(invalid_utf8, timeout=10)
        except HTTPError as exc:
            body = json.loads(exc.read().decode())
            assert exc.code == 400
            assert body["error"]["kind"] == "bad_request"
            assert "Invalid UTF-8" in body["error"]["message"]
        else:
            raise AssertionError("invalid UTF-8 unexpectedly succeeded")

        post_json(
            f"http://127.0.0.1:{port}/rpc",
            {"jsonrpc": "2.0", "id": 1, "method": "shutdown", "params": {}},
        )
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_marionette_mcp_http_transport_supports_auth_sse_and_compatibility_methods(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--venv",
            "none",
            "--transport",
            "http",
            "--port",
            str(port),
            "--http-auth-token",
            "secret",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        assert wait_for_json(f"{url}/health") == {"status": "ok"}

        with pytest.raises(HTTPError) as unauthorized:
            urlopen(f"{url}/tools", timeout=10)
        assert unauthorized.value.code == 401
        assert unauthorized.value.headers["www-authenticate"] == "Bearer"
        assert json.loads(unauthorized.value.read().decode()) == {
            "error": {"kind": "unauthorized", "message": "Bearer authentication required"}
        }

        events_request = Request(f"{url}/events", headers={"authorization": "Bearer secret"})
        with urlopen(events_request, timeout=10) as response:
            body = response.read().decode()
            assert response.headers["content-type"].startswith("text/event-stream")
        assert "event: ready" in body
        assert '"session_id"' in body

        initialized = post_json(
            f"{url}/rpc",
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            auth_token="secret",
        )
        listed = post_json(
            f"{url}/rpc",
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            auth_token="secret",
        )
        resources = post_json(
            f"{url}/rpc",
            {"jsonrpc": "2.0", "id": 3, "method": "resources/list", "params": {}},
            auth_token="secret",
        )
        prompts = post_json(
            f"{url}/rpc",
            {"jsonrpc": "2.0", "id": 4, "method": "prompts/list", "params": {}},
            auth_token="secret",
        )
        shutdown = post_json(
            f"{url}/rpc",
            {"jsonrpc": "2.0", "id": 5, "method": "shutdown", "params": {}},
            auth_token="secret",
        )

        assert initialized["result"]["capabilities"] == {"tools": {}, "resources": {}, "prompts": {}}
        assert listed["result"]["tools"][0]["name"] == "run_code"
        assert resources["result"] == {"resources": []}
        assert prompts["result"] == {"prompts": []}
        assert shutdown["result"] == {"ok": True}
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_marionette_mcp_reports_configuration_errors() -> None:
    completed = subprocess.run(
        [sys.executable, "-m", "marionette.cli.mcp"],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "one of --base, --storage, --redis, or --remote-url is required" in completed.stderr


def test_marionette_mcp_rejects_local_storage_flags_for_remote_mode(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--remote-url",
            "http://127.0.0.1:8080",
            "--storage",
            str(tmp_path / "storage"),
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "--storage, --redis, --base, and --tools cannot be used with --remote-url" in completed.stderr


def test_marionette_mcp_reports_startup_failures_without_tracebacks(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--venv",
            "existing",
            "--python",
            str(tmp_path / "missing-python"),
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        input='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n',
        timeout=10,
    )

    assert completed.returncode == 1
    assert "failed to start Marionette MCP server" in completed.stderr
    assert "missing-python" in completed.stderr
    assert "Traceback" not in completed.stderr


def test_marionette_mcp_stdio_reports_parse_errors_and_keeps_running(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    process = subprocess.Popen(
        [sys.executable, "-m", "marionette.cli.mcp", "--base", str(base), "--venv", "none"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdin is not None
        assert process.stdout is not None
        process.stdin.write("{not json\n")
        process.stdin.flush()
        parse_error = json.loads(process.stdout.readline())
        initialized = request(process, 1, "initialize")
        shutdown = request(process, 2, "shutdown")

        assert parse_error["error"]["code"] == -32700
        assert "Malformed JSON" in parse_error["error"]["message"]
        assert initialized["serverInfo"]["name"] == "marionette"
        assert shutdown == {"ok": True}
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_json(url: str) -> dict[str, Any]:
    deadline = time.monotonic() + 10
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=0.2) as response:
                return dict(json.loads(response.read().decode()))
        except Exception as exc:
            last_error = exc
            time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {url}: {last_error}")


def post_json(url: str, payload: dict[str, Any], *, auth_token: str | None = None) -> dict[str, Any]:
    headers = {"content-type": "application/json"}
    if auth_token is not None:
        headers["authorization"] = f"Bearer {auth_token}"
    request = Request(url, data=json.dumps(payload).encode(), headers=headers, method="POST")
    with urlopen(request, timeout=10) as response:
        return dict(json.loads(response.read().decode()))
