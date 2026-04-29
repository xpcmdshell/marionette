from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from marionette import CodeRuntime, FileStorage


def write_operator_workspace(base: Path) -> None:
    storage = FileStorage(base, allow_runtime_deps=True, layout="flat")
    storage.artifact_store().save("reports/source.json", {"source": "local"}, description="Source report")
    storage.dependency_store().add("packaging")
    (base / "tools").mkdir(parents=True, exist_ok=True)
    (base / "tools" / "text.yaml").write_text(
        f"""
name: text
description: Text utility
command:
  - {sys.executable}
  - -c
  - "import argparse; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(a.text.upper())"
recipes:
  upper:
    description: Uppercase text
    params:
      text: {{}}
""".lstrip()
    )
    (base / "workflows" / "summarize.py").write_text(
        '''"""Summarize a saved report."""

async def run(prefix: str) -> str:
    report = await artifacts.load("reports/source.json")
    return f"{prefix}:{report['source']}"
'''
    )


def run_store(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "marionette.cli.store", *args],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def test_store_cli_bootstrap_list_diff_pull_and_runtime_reuse(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    pulled = tmp_path / "pulled"
    write_operator_workspace(source)

    bootstrapped = run_store("bootstrap", "--source", str(source), "--target", str(target), "--type", "all", "--clear")
    listed = run_store("list", "--target", str(target), "--type", "all")
    unchanged = run_store("diff", "--source", str(source), "--target", str(target), "--type", "all")
    pulled_result = run_store("pull", "--target", str(target), "--dest", str(pulled), "--type", "all")

    assert json.loads(bootstrapped.stdout) == {
        "artifacts": ["reports/source.json"],
        "deps": ["packaging"],
        "tools": ["text.yaml"],
        "workflows": ["summarize"],
    }
    assert json.loads(listed.stdout) == {
        "artifacts": ["reports/source.json"],
        "deps": ["packaging"],
        "tools": ["text.yaml"],
        "workflows": ["summarize"],
    }
    assert json.loads(unchanged.stdout) == {
        "artifacts": {"=": ["reports/source.json"], "+": [], "-": [], "~": []},
        "deps": {"=": ["packaging"], "+": [], "-": [], "~": []},
        "tools": {"=": ["text.yaml"], "+": [], "-": [], "~": []},
        "workflows": {"=": ["summarize"], "+": [], "-": [], "~": []},
    }
    assert json.loads(pulled_result.stdout) == {
        "artifacts": ["reports/source.json"],
        "deps": ["packaging"],
        "tools": ["text.yaml"],
        "workflows": ["summarize"],
    }

    runtime = CodeRuntime.from_base(pulled, venv="none")
    result = None

    async def run_pulled() -> None:
        nonlocal result
        async with runtime:
            result = await runtime.run(
                '''
upper = await tools.text.upper(text="review")
summary = await workflows.summarize(prefix=upper)
{"upper": upper, "summary": summary, "deps": await deps.list()}
''',
                timeout=10.0,
            )

    import asyncio

    asyncio.run(run_pulled())
    assert result is not None
    assert result.status == "ok"
    assert result.value == {"upper": "REVIEW", "summary": "REVIEW:local", "deps": ["packaging"]}


def test_store_cli_reports_stable_diff_for_added_removed_and_changed_items(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    write_operator_workspace(source)
    run_store("bootstrap", "--source", str(source), "--target", str(target), "--type", "all", "--clear")

    (source / "workflows" / "summarize.py").write_text(
        '''"""Changed workflow."""

async def run(prefix: str) -> str:
    return f"changed:{prefix}"
'''
    )
    (source / "workflows" / "new_workflow.py").write_text("async def run() -> str:\n    return 'new'\n")
    (target / "tools" / "text.yaml").unlink()
    FileStorage(target, layout="flat").dependency_store().add("attrs")

    diff = json.loads(run_store("diff", "--source", str(source), "--target", str(target), "--type", "all").stdout)

    assert diff["workflows"] == {"=": [], "+": [], "-": ["new_workflow"], "~": ["summarize"]}
    assert diff["tools"] == {"=": [], "+": [], "-": ["text.yaml"], "~": []}
    assert diff["deps"] == {"=": ["packaging"], "+": ["attrs"], "-": [], "~": []}


def test_store_cli_includes_yaml_yml_and_json_tool_definitions(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    pulled = tmp_path / "pulled"
    tools = source / "tools"
    tools.mkdir(parents=True)
    (tools / "cli.yaml").write_text("name: cli\ncommand: [python, -c, print('ok')]\n")
    (tools / "http.yml").write_text("name: api\ntype: http\nbase_url: http://127.0.0.1\nendpoints: {}\n")
    (tools / "mcp.json").write_text(json.dumps({"name": "clock", "type": "mcp", "session_factory": "myapp:create"}))

    bootstrapped = run_store("bootstrap", "--source", str(source), "--target", str(target), "--type", "tools", "--clear")
    listed = run_store("list", "--target", str(target), "--type", "tools")
    unchanged = run_store("diff", "--source", str(source), "--target", str(target), "--type", "tools")
    pulled_result = run_store("pull", "--target", str(target), "--dest", str(pulled), "--type", "tools")

    expected = ["cli.yaml", "http.yml", "mcp.json"]
    assert json.loads(bootstrapped.stdout) == {"tools": expected}
    assert json.loads(listed.stdout) == {"tools": expected}
    assert json.loads(unchanged.stdout) == {"tools": {"=": expected, "+": [], "-": [], "~": []}}
    assert json.loads(pulled_result.stdout) == {"tools": expected}
    assert sorted(path.name for path in (pulled / "tools").iterdir()) == expected


def test_store_cli_rejects_paths_that_escape_workspace(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.store",
            "pull",
            "--target",
            str(tmp_path / "target"),
            "--dest",
            str(tmp_path / "dest"),
            "--type",
            "artifacts",
            "--name",
            "../escape.json",
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "escapes storage root" in completed.stderr


def test_store_cli_rejects_bootstrap_clear_when_source_and_target_are_same(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    write_operator_workspace(workspace)

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.store",
            "bootstrap",
            "--source",
            str(workspace),
            "--target",
            str(workspace),
            "--type",
            "all",
            "--clear",
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "--clear cannot be used when source and target are the same workspace" in completed.stderr
    assert (workspace / "workflows" / "summarize.py").exists()
    assert (workspace / "artifacts" / "reports" / "source.json").exists()


def test_store_cli_clear_removes_legacy_workflow_subdirectories(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    write_operator_workspace(source)
    (target / "workflows" / "legacy").mkdir(parents=True)
    (target / "workflows" / "legacy" / "old.py").write_text("async def run():\n    return 'old'\n")

    run_store("bootstrap", "--source", str(source), "--target", str(target), "--type", "workflows", "--clear")

    assert not (target / "workflows" / "legacy").exists()
    assert (target / "workflows" / "summarize.py").exists()
