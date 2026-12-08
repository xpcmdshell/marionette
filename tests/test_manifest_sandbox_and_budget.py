from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from marionette import (
    LocalPython,
    OutputBudget,
    Pyodide,
    Runtime,
    RuntimeClient,
    Sandbox,
    WorkspaceConfig,
)


def _mcp_value(result: object) -> object:
    structured = getattr(result, "structuredContent", None)
    if isinstance(structured, dict) and "result" in structured and len(structured) == 1:
        return structured["result"]
    if structured is not None:
        return structured
    content = getattr(result, "content", [])
    if not content:
        return None
    text = getattr(content[0], "text", "")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


@pytest.mark.asyncio
async def test_pyodide_sandbox_scoped_read_and_write_paths(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    ro_dir = tmp_path / "datasets"
    rw_dir = tmp_path / "exports"
    secret_dir = tmp_path / "private"
    ro_dir.mkdir()
    rw_dir.mkdir()
    secret_dir.mkdir()
    (ro_dir / "metrics.csv").write_text("service,errors\ncheckout,7\n", encoding="utf-8")
    (secret_dir / "secret.txt").write_text("do-not-read", encoding="utf-8")

    with pytest.raises(ValueError, match="fs='vfs'"):
        Sandbox(fs="real", read_paths=(str(ro_dir),))
    with pytest.raises(ValueError, match="reserved"):
        Sandbox(fs="vfs", read_paths=("/",))

    sandbox = Sandbox(
        fs="vfs",
        network="deny",
        commands="deny",
        read_paths=(ro_dir,),
        write_paths=(rw_dir,),
    )
    async with Runtime() as runtime:
        async with runtime.session(
            executor=Pyodide(
                deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
                deno_dir=deno_cache_dir,
                sandbox=sandbox,
            )
        ) as session:
            result = (
                await session.run(
                    f"""
import os
from pathlib import Path

ro_text = Path({str(ro_dir / "metrics.csv")!r}).read_text()

ro_write_blocked = False
try:
    Path({str(ro_dir / "tamper.txt")!r}).write_text("nope")
except PermissionError:
    ro_write_blocked = True

dotdot_blocked = False
try:
    with open({str(rw_dir)!r} + "/../datasets/dotdot.txt", "w") as handle:
        handle.write("nope")
except PermissionError:
    dotdot_blocked = True

symlink_blocked = False
try:
    os.symlink("metrics.csv", {str(ro_dir / "newlink")!r})
except PermissionError:
    symlink_blocked = True

secret_read_blocked = False
try:
    Path({str(secret_dir / "secret.txt")!r}).read_text()
except Exception:
    secret_read_blocked = True

out_path = Path({str(rw_dir / "summary.txt")!r})
out_path.write_text("ok:" + ro_text.splitlines()[1])

{{
    "ro_text": ro_text,
    "ro_write_blocked": ro_write_blocked,
    "dotdot_blocked": dotdot_blocked,
    "symlink_blocked": symlink_blocked,
    "secret_read_blocked": secret_read_blocked,
}}
"""
                )
            ).raise_for_status()

    assert result.value == {
        "ro_text": "service,errors\ncheckout,7\n",
        "ro_write_blocked": True,
        "dotdot_blocked": True,
        "symlink_blocked": True,
        "secret_read_blocked": True,
    }
    assert not (ro_dir / "tamper.txt").exists()
    assert not (ro_dir / "dotdot.txt").exists()
    assert not (ro_dir / "newlink").exists()
    assert (rw_dir / "summary.txt").read_text(encoding="utf-8") == "ok:checkout,7"


@pytest.mark.asyncio
async def test_output_budget_spills_oversized_value_and_stdout_to_artifacts(
    tmp_path: Path,
) -> None:
    budget = OutputBudget(
        max_value_bytes=250,
        max_stdout_bytes=120,
        artifact_prefix="_outputs",
        preview_chars=80,
    )
    async with Runtime.from_base(tmp_path / "workspace") as runtime:
        async with runtime.agent_session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
            output_budget=budget,
        ) as agent:
            python_tool, _ = agent.as_tools()

            turn1 = await python_tool(
                code="""
for i in range(40):
    print(f"log-line-{i:02d}-payload")
[{"id": i, "service": "checkout" if i % 2 == 0 else "search", "ms": i * 10} for i in range(60)]
"""
            )
            assert turn1["status"] == "ok"
            assert "spilled" in turn1
            assert "value" in turn1["spilled"]
            assert "stdout" in turn1["spilled"]
            assert turn1["value"]["_truncated"] is True
            assert turn1["value"]["type"] == "list"
            assert turn1["value"]["length"] == 60
            assert len(turn1["stdout"]) <= 120

            value_artifact = turn1["spilled"]["value"]["artifact"]
            stdout_artifact = turn1["spilled"]["stdout"]["artifact"]

            # Turn 2 loads the real structured Python list from the spilled artifact and slices it.
            turn2 = await python_tool(
                code=f"""
rows = await artifacts.load({value_artifact!r})
logs = await artifacts.load({stdout_artifact!r})
{{
    "count": len(rows),
    "checkout_count": sum(1 for row in rows if row["service"] == "checkout"),
    "log_lines": len(logs.splitlines()),
}}
"""
            )
            assert turn2["status"] == "ok"
            assert "spilled" not in turn2
            assert turn2["value"] == {"count": 60, "checkout_count": 30, "log_lines": 40}

            # Oversized single list element stays bounded by preview_chars.
            big_single = await python_tool(code='[{"big": "A" * 5000}]')
            assert big_single["status"] == "ok"
            assert len(json.dumps(big_single["value"])) < 400
            assert "sample" not in big_single["value"]

            # Spilled str and bytes values reload cleanly with original types on FileStorage.
            spilled_str = await python_tool(code='"hello world " * 40')
            assert spilled_str["spilled"]["value"]["artifact"].endswith(".txt")
            reloaded_str = await python_tool(
                code=f'await artifacts.load({spilled_str["spilled"]["value"]["artifact"]!r}) == "hello world " * 40'
            )
            assert reloaded_str["value"] is True

            spilled_bytes = await python_tool(code=r'b"\xff\xfe" * 200')
            assert spilled_bytes["spilled"]["value"]["artifact"].endswith(".bin")
            reloaded_bytes = await python_tool(
                code=f'await artifacts.load({spilled_bytes["spilled"]["value"]["artifact"]!r}) == b"\\xff\\xfe" * 200'
            )
            assert reloaded_bytes["value"] is True


@pytest.mark.asyncio
async def test_workspace_manifest_powers_sdk_mcp_and_satellite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools_dir = tmp_path / "tools"
    tools_dir.mkdir()
    (tools_dir / "ops.yaml").write_text(
        f"""
name: ops
description: Ops tools
command:
  - {sys.executable}
  - -c
  - "import sys; print('ok:' + ' '.join(sys.argv[1:]))"
recipes:
  ping:
    description: Ping a service
    params:
      service: {{}}
  secret:
    description: Read a restricted secret
    params:
      name: {{}}
""".lstrip(),
        encoding="utf-8",
    )

    manifest_path = tmp_path / "marionette.toml"
    manifest_path.write_text(
        """
[workspace]
storage = "file"
path = "./state"
allow_runtime_deps = false

[executor]
type = "local"
python = "${TEST_MARIONETTE_PYTHON}"
workdir = "./work"
startup_timeout = 30

[tools]
directories = ["./tools"]

[deps]
sync_on_start = false

[policy]
max_tool_calls_per_run = 3
audit_jsonl = "./state/audit.jsonl"

[[policy.rules]]
action = "tools.ops.secret"
effect = "deny"
rule_id = "no-ops-secret"
reason = "Secret tool blocked by manifest"

[[policy.rules]]
action = "artifacts.delete"
effect = "deny"
rule_id = "no-artifact-delete"
reason = "Artifact deletion blocked by manifest"

[output_budget]
max_value_bytes = 200
artifact_prefix = "_spilled"
""".lstrip(),
        encoding="utf-8",
    )

    # Missing env var must fail closed.
    monkeypatch.delenv("TEST_MARIONETTE_PYTHON", raising=False)
    with pytest.raises(ValueError, match="TEST_MARIONETTE_PYTHON"):
        WorkspaceConfig.from_file(manifest_path)

    # Missing [executor] must fail closed.
    bad_manifest = tmp_path / "missing-exec.toml"
    bad_manifest.write_text('[workspace]\npath = "./s"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="executor"):
        WorkspaceConfig.from_file(bad_manifest)

    # [sandbox] on local executor, string read_paths, and unknown keys must fail closed.
    bad_sandbox = tmp_path / "bad-sandbox.toml"
    bad_sandbox.write_text('[executor]\ntype = "local"\n[sandbox]\nnetwork = "deny"\n')
    with pytest.raises(ValueError, match="sandbox"):
        WorkspaceConfig.from_file(bad_sandbox)

    bad_str_list = tmp_path / "bad-str-list.toml"
    bad_str_list.write_text('[executor]\ntype = "pyodide"\n[sandbox]\nwrite_paths = "/tmp"\n')
    with pytest.raises(ValueError, match="list of strings"):
        WorkspaceConfig.from_file(bad_str_list)

    bad_key = tmp_path / "bad-key.toml"
    bad_key.write_text('[executor]\ntype = "local"\n[policy]\ndefault = "deny"\n')
    with pytest.raises(ValueError, match="unknown key"):
        WorkspaceConfig.from_file(bad_key)

    monkeypatch.setenv("TEST_MARIONETTE_PYTHON", sys.executable)

    # 1. Python SDK via Runtime.from_config(...)
    async with Runtime.from_config(manifest_path) as configured:
        async with configured.agent_session() as agent:
            python_tool, _ = agent.as_tools()

            ok = await python_tool(code='await tools.ops.ping(service="api")')
            assert ok["status"] == "ok"
            assert "ok:" in str(ok["value"])

            denied = await python_tool(code='await tools.ops.secret(name="db")')
            assert denied["status"] == "error"
            assert "no-ops-secret" in denied["error"]["message"]

            spilled = await python_tool(code='[{"n": i, "text": "x" * 20} for i in range(25)]')
            assert spilled["status"] == "ok"
            assert spilled["spilled"]["value"]["artifact"].startswith("_spilled/")

    audit_lines = (tmp_path / "state" / "audit.jsonl").read_text(encoding="utf-8").splitlines()
    assert any("no-ops-secret" in line for line in audit_lines)

    # 2. MCP CLI via marionette-mcp --config marionette.toml
    env = {**os.environ, "TEST_MARIONETTE_PYTHON": sys.executable}
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "marionette.cli.mcp", "--config", str(manifest_path)],
        env=env,
    )
    async with (
        stdio_client(params) as (reader, writer),
        ClientSession(reader, writer) as client,
    ):
        await client.initialize()
        mcp_denied = await client.call_tool(
            "run_code", {"code": 'await tools.ops.secret(name="db")'}
        )
        assert mcp_denied.isError
        assert "no-ops-secret" in str(_mcp_value(mcp_denied))

        mcp_spilled = await client.call_tool(
            "run_code", {"code": '[{"n": i, "text": "y" * 20} for i in range(25)]'}
        )
        assert not mcp_spilled.isError
        payload = _mcp_value(mcp_spilled)
        assert isinstance(payload, dict)
        assert "spilled" in payload

    # 3. Satellite CLI config loader works even when MARIONETTE_REDIS_URL is exported in env.
    from marionette.cli.satellite import build_parser, build_server_from_args, validate_serve_args

    monkeypatch.setenv("MARIONETTE_REDIS_URL", "redis://unused-env-host:6379/0")
    sat_args = build_parser().parse_args(
        [
            "serve",
            "--config",
            str(manifest_path),
            "--port",
            "0",
            "--auth-token",
            "sat-manifest-token",
        ]
    )
    validate_serve_args(sat_args)
    satellite = build_server_from_args(sat_args)
    await satellite.start()
    try:
        async with RuntimeClient.connect(satellite.url, token="sat-manifest-token") as rclient:
            async with rclient.session() as rsession:
                res = await rsession.run('await tools.ops.secret(name="db")')
                assert res.status == "error"
                assert res.error is not None
                assert "no-ops-secret" in res.error.message
    finally:
        await satellite.close()
        close = getattr(satellite.runtime.storage, "close", None)
        if callable(close):
            close()
