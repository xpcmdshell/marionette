from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


def run_tools_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "marionette.cli.tools", *args],
        text=True,
        capture_output=True,
        check=True,
    )


def test_tools_cli_validate_and_inspect_preview_generated_bindings(tmp_path: Path) -> None:
    script = tmp_path / "echo.py"
    script.write_text(
        "import argparse; p=argparse.ArgumentParser(); p.add_argument('--text'); print(p.parse_args().text)"
    )
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    (tools_path / "text.yaml").write_text(
        f"""
name: text
type: cli
description: Text utility
command:
  - {sys.executable}
  - {script}
recipes:
  echo:
    description: Echo text
    params:
      text: {{}}
""".strip()
    )

    validated = json.loads(run_tools_cli("validate", str(tools_path)).stdout)
    inspected = json.loads(run_tools_cli("inspect", str(tools_path)).stdout)

    assert validated == {
        "status": "ok",
        "bindings": ["text.echo"],
        "namespaces": [
            {
                "name": "text",
                "description": "Text utility",
                "bindings": ["text.echo"],
                "tags": ["cli", "yaml"],
            }
        ],
    }
    assert inspected["bindings"] == ["text.echo"]
    assert inspected["tools"] == [
        {
            "name": "text.echo",
            "description": "Echo text",
            "parameters": ["text"],
            "required": ["text"],
            "tags": ["cli", "yaml"],
            "namespace_description": "Text utility",
        }
    ]


def test_tools_cli_validate_reports_config_errors(tmp_path: Path) -> None:
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    (tools_path / "bad.yaml").write_text(
        """
name: bad
type: mcp
transport: stdio
""".strip()
    )

    completed = subprocess.run(
        [sys.executable, "-m", "marionette.cli.tools", "validate", str(tools_path)],
        text=True,
        capture_output=True,
    )

    assert completed.returncode == 1
    assert "command" in completed.stderr
