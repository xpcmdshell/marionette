from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from marionette import (
    AuditLog,
    LocalPython,
    PolicyDecision,
    Runtime,
    ToolConfig,
    load_tool_providers,
    policy_middleware,
)

from .conftest import free_port, terminate_process, wait_for_port

pytestmark = pytest.mark.e2e


@pytest.mark.asyncio
async def test_public_runtime_facade_drives_real_cli_http_mcp_tools_policy_and_streaming(
    tmp_path: Path,
) -> None:
    rg = shutil.which("rg")
    if rg is None:
        pytest.skip("ripgrep is required for the real CLI tool journey")
    base = tmp_path / ".marionette"
    tools = base / "tools"
    tools.mkdir(parents=True)
    (base / "data.md").write_text("alpha service\nbeta service\n")

    http_port = free_port()
    api = _start_http_api(tmp_path, http_port)
    mcp_server = _write_mcp_server(tmp_path)
    audit = AuditLog()

    try:
        _write_tool_configs(tools, rg=rg, http_port=http_port, mcp_server=mcp_server)
        runtime = Runtime.from_base(
            base,
            tools=ToolConfig.local(
                load_tool_providers(tools),
                middleware=[policy_middleware(_tool_policy, audit_log=audit)],
            ),
        )

        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                async with session.stream(
                    """
print("journey-start")
matches = await tools.ripgrep.text(pattern="alpha", path="data.md")
doc = await tools.runbook.lookup(service="payments", kind="runbook")
reversed_text = await tools.echo.reverse(text="abc")
await artifacts.save("journey/result.json", {
    "matches": matches,
    "doc": doc,
    "reversed": reversed_text,
})
{"doc": doc, "reversed": reversed_text}
""",
                    timeout=30.0,
                ) as stream:
                    events = [event async for event in stream]
                denied = await session.run(
                    'await tools.runbook.lookup(service="secret", kind="runbook")', timeout=30.0
                )
                reopened = await session.run(
                    'await artifacts.load("journey/result.json")', timeout=30.0
                )

        kinds = [event.kind for event in events]
        assert events[-1].data["status"] == "ok"
        assert events[-1].data["value"]["doc"] == {
            "service": "payments",
            "kind": "runbook",
            "owner": "ops",
        }
        assert events[-1].data["value"]["reversed"] == {"reversed": "cba"}
        assert "stdout" in kinds
        assert "tools.call.started" in kinds
        assert "tools.call.completed" in kinds
        assert "artifacts.save.completed" in kinds
        assert denied.status == "error"
        assert "Policy denied tool call runbook.lookup" in denied.error.message
        assert reopened.status == "ok"
        assert "alpha service" in reopened.value["matches"]
        assert reopened.value["doc"]["owner"] == "ops"
        assert [entry["kind"] for entry in audit.entries()] == [
            "tool.policy.allowed",
            "tool.call.completed",
            "tool.policy.allowed",
            "tool.call.completed",
            "tool.policy.allowed",
            "tool.call.completed",
            "tool.policy.denied",
        ]
    finally:
        terminate_process(api)


@pytest.mark.network
@pytest.mark.asyncio
async def test_managed_venv_syncs_preconfigured_dependency_across_reopened_runtime(
    tmp_path: Path,
) -> None:
    if os.environ.get("MARIONETTE_RUN_NETWORK_E2E") != "1":
        pytest.skip("set MARIONETTE_RUN_NETWORK_E2E=1 to run dependency-install E2E tests")
    base = tmp_path / ".marionette"
    base.mkdir()
    (base / "requirements.txt").write_text("packaging\n")

    first = Runtime.from_base(base)
    async with first:
        async with first.session(
            executor=LocalPython(workdir=tmp_path / "first-work"),
            sync_deps=True,
        ) as session:
            installed = await session.run(
                """
from packaging.version import Version
{"version": str(Version("1.2.3")), "deps": await deps.list()}
""",
                timeout=60.0,
            )

    second = Runtime.from_base(base)
    async with second:
        async with second.session(
            executor=LocalPython(workdir=tmp_path / "second-work"),
            sync_deps=True,
        ) as session:
            reopened = await session.run(
                """
from packaging.version import Version
str(Version("2.0.0"))
""",
                timeout=60.0,
            )

    assert installed.status == "ok"
    assert installed.value == {"version": "1.2.3", "deps": ["packaging"]}
    assert reopened.status == "ok"
    assert reopened.value == "2.0.0"


def _tool_policy(request: object, _context: object) -> PolicyDecision:
    name = str(getattr(request, "name", ""))
    arguments = dict(getattr(request, "arguments", {}) or {})
    if name == "runbook.lookup" and arguments.get("service") == "secret":
        return PolicyDecision.deny(
            rule_id="no-secret-runbooks", reason="secret runbooks require approval"
        )
    return PolicyDecision.allow(rule_id="e2e-allowed", reason="tool is allowed in the E2E journey")


def _start_http_api(tmp_path: Path, port: int) -> subprocess.Popen[str]:
    server = tmp_path / "runbook_api.py"
    server.write_text(
        f"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlsplit(self.path)
        if not parsed.path.startswith('/runbooks/'):
            self.send_response(404)
            self.end_headers()
            return
        service = parsed.path.rsplit('/', 1)[-1]
        kind = parse_qs(parsed.query).get('kind', ['runbook'])[0]
        data = json.dumps({{'service': service, 'kind': kind, 'owner': 'ops'}}).encode()
        self.send_response(200)
        self.send_header('content-type', 'application/json')
        self.send_header('content-length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_args):
        return


ThreadingHTTPServer(('127.0.0.1', {port}), Handler).serve_forever()
""".strip()
    )
    process = subprocess.Popen(
        [sys.executable, str(server)], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    wait_for_port(port, process)
    return process


def _write_mcp_server(tmp_path: Path) -> Path:
    server = tmp_path / "echo_mcp.py"
    server.write_text(
        """
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("echo")


@mcp.tool()
def reverse(text: str) -> dict[str, str]:
    "Reverse text."
    return {"reversed": text[::-1]}


if __name__ == "__main__":
    mcp.run()
""".strip()
    )
    return server


def _write_tool_configs(tools: Path, *, rg: str, http_port: int, mcp_server: Path) -> None:
    workspace = tools.parent
    (tools / "search.yaml").write_text(
        f"""
name: ripgrep
type: cli
description: Real ripgrep search
command: {json.dumps(rg)}
cwd: {json.dumps(str(workspace))}
schema:
  positional:
    - name: pattern
      required: true
    - name: path
      default: "."
recipes:
  text:
    description: Search text with ripgrep
    params:
      pattern: {{}}
      path: {{default: "."}}
""".strip()
    )
    (tools / "runbook.yaml").write_text(
        f"""
name: runbook
type: http
description: Real local HTTP runbook API
base_url: http://127.0.0.1:{http_port}
endpoints:
  lookup:
    method: GET
    path: /runbooks/{{service}}
    params:
      service: {{in: path}}
      kind: {{in: query, default: runbook}}
""".strip()
    )
    (tools / "echo.yaml").write_text(
        f"""
name: echo
type: mcp
description: Real stdio MCP echo server
transport: stdio
command: {json.dumps(sys.executable)}
args:
  - {json.dumps(str(mcp_server))}
timeout: 15
""".strip()
    )
