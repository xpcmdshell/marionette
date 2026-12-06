from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from marionette import LocalPython, Runtime, ToolConfig
from marionette.tools import load_tool_providers


@pytest.mark.asyncio
async def test_yaml_cli_schema_builds_positionals_flags_env_and_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = tmp_path / "argv_tool.py"
    script.write_text(
        """
from __future__ import annotations

import json
import os
import pathlib
import sys

print(json.dumps({
    "argv": sys.argv[1:],
    "cwd": pathlib.Path.cwd().name,
    "token": os.environ["MARIONETTE_CLI_TEST_TOKEN"],
}))
""".strip()
    )
    cli_cwd = tmp_path / "cli-cwd"
    cli_cwd.mkdir()
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    monkeypatch.setenv("MARIONETTE_CLI_TEST_TOKEN", "configured-cli-secret")
    (tools_path / "grep.yaml").write_text(
        f"""
name: grep
type: cli
description: Local text search
command: {json.dumps(sys.executable)}
args:
  - {json.dumps(str(script))}
cwd: {json.dumps(str(cli_cwd))}
env:
  MARIONETTE_CLI_TEST_TOKEN: ${{MARIONETTE_CLI_TEST_TOKEN}}
schema:
  options:
    ignore_case:
      type: boolean
      short: i
    glob:
      type: array
      flag: --glob
    context:
      type: integer
      short: C
  positional:
    - name: pattern
      required: true
    - name: path
      default: src
recipes:
  text:
    description: Search text in a path
    params:
      pattern: {{}}
      path:
        default: src
      ignore_case:
        default: false
      glob:
        required: false
      context:
        default: 0
""".strip()
    )

    runtime = Runtime(tools=ToolConfig.directory(tools_path))

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            valid = await session.run(
                """
callables = await tools.grep.list()
value = await tools.grep.text(
    pattern="Needle",
    ignore_case=True,
    glob=["*.py", "*.md"],
    context=2,
)
{"callables": callables, "value": value}
""",
                timeout=20.0,
            )
            invalid = await session.run(
                'await tools.grep.text(pattern="Needle", surprise=True)',
                timeout=20.0,
            )

    assert valid.status == "ok"
    assert valid.value["callables"] == [
        {
            "name": "text",
            "description": "Search text in a path",
            "parameters": ["pattern", "path", "ignore_case", "glob", "context"],
            "required": ["pattern"],
            "tags": ["cli", "yaml"],
        }
    ]
    assert valid.value["value"] == {
        "argv": ["-i", "--glob", "*.py", "--glob", "*.md", "-C", "2", "Needle", "src"],
        "cwd": "cli-cwd",
        "token": "configured-cli-secret",
    }
    assert invalid.status == "error"
    assert "Unexpected argument" in invalid.error.message
    assert "surprise" in invalid.error.message


def test_yaml_cli_schema_reports_missing_interpolated_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    monkeypatch.delenv("MARIONETTE_CLI_REALLY_MISSING_TOKEN", raising=False)
    (tools_path / "grep.yaml").write_text(
        """
name: grep
type: cli
command: rg
env:
  TOKEN: ${MARIONETTE_CLI_REALLY_MISSING_TOKEN}
recipes:
  text:
    params:
      pattern: {}
""".strip()
    )

    with pytest.raises(ValueError, match="MARIONETTE_CLI_REALLY_MISSING_TOKEN"):
        load_tool_providers(tools_path)
