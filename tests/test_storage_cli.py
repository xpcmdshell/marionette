from __future__ import annotations

import json
import subprocess
import sys
import threading
from pathlib import Path

import fakeredis

from marionette import FileStorage, LocalPython, RedisStorage, Runtime
from marionette.cli.store import _canonical_redis_url


def write_operator_workspace(base: Path) -> None:
    storage = FileStorage(base, allow_runtime_deps=True, layout="flat")
    storage.artifact_store().save(
        "reports/source.json", {"source": "local"}, description="Source report"
    )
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


class FakeRedisServer:
    def __init__(self) -> None:
        import socket

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = int(sock.getsockname()[1])
        self.url = f"redis://127.0.0.1:{self.port}/0"
        self._server = fakeredis.TcpFakeServer(("127.0.0.1", self.port))
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> FakeRedisServer:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


def test_store_cli_bootstrap_list_diff_pull_and_runtime_reuse(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    pulled = tmp_path / "pulled"
    write_operator_workspace(source)

    bootstrapped = run_store(
        "bootstrap", "--source", str(source), "--target", str(target), "--type", "all", "--clear"
    )
    listed = run_store("list", "--target", str(target), "--type", "all")
    unchanged = run_store("diff", "--source", str(source), "--target", str(target), "--type", "all")
    pulled_result = run_store(
        "pull", "--target", str(target), "--dest", str(pulled), "--type", "all"
    )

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

    runtime = Runtime.from_base(pulled)
    result = None

    async def run_pulled() -> None:
        nonlocal result
        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=pulled / "work", python=sys.executable)
            ) as session:
                result = await session.run(
                    """
upper = await tools.text.upper(text="review")
summary = await workflows.summarize(prefix=upper)
{"upper": upper, "summary": summary, "deps": await deps.list()}
""",
                    timeout=10.0,
                )

    import asyncio

    asyncio.run(run_pulled())
    assert result is not None
    assert result.status == "ok"
    assert result.value == {"upper": "REVIEW", "summary": "REVIEW:local", "deps": ["packaging"]}


def test_store_cli_bootstraps_file_workspace_to_redis_and_pulls_reusable_copy(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    copied = tmp_path / "copied"
    pulled = tmp_path / "pulled"
    write_operator_workspace(source)

    with FakeRedisServer() as redis:
        redis_args = ["--redis-prefix", "ops", "--workspace-id", "team-a"]
        bootstrapped = run_store(
            "bootstrap",
            "--source",
            str(source),
            "--target",
            redis.url,
            "--type",
            "all",
            "--clear",
            *redis_args,
        )
        listed = run_store("list", "--target", redis.url, "--type", "all", *redis_args)
        unchanged = run_store(
            "diff", "--source", str(source), "--target", redis.url, "--type", "all", *redis_args
        )
        copied_result = run_store(
            "bootstrap",
            "--source",
            redis.url,
            "--target",
            str(copied),
            "--type",
            "all",
            "--clear",
            *redis_args,
        )
        pulled_result = run_store(
            "pull", "--target", redis.url, "--dest", str(pulled), "--type", "all", *redis_args
        )

    expected_list = {
        "artifacts": ["reports/source.json"],
        "deps": ["packaging"],
        "tools": ["text.yaml"],
        "workflows": ["summarize"],
    }
    assert json.loads(bootstrapped.stdout) == expected_list
    assert json.loads(listed.stdout) == expected_list
    assert json.loads(unchanged.stdout) == {
        "artifacts": {"=": ["reports/source.json"], "+": [], "-": [], "~": []},
        "deps": {"=": ["packaging"], "+": [], "-": [], "~": []},
        "tools": {"=": ["text.yaml"], "+": [], "-": [], "~": []},
        "workflows": {"=": ["summarize"], "+": [], "-": [], "~": []},
    }
    assert json.loads(copied_result.stdout) == expected_list
    assert json.loads(pulled_result.stdout) == expected_list
    assert (copied / "tools" / "text.yaml").exists()

    runtime = Runtime.from_base(pulled)
    result = None

    async def run_pulled() -> None:
        nonlocal result
        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=pulled / "work", python=sys.executable)
            ) as session:
                result = await session.run(
                    """
upper = await tools.text.upper(text="redis")
summary = await workflows.summarize(prefix=upper)
{"upper": upper, "summary": summary, "artifact": await artifacts.load("reports/source.json"), "deps": await deps.list()}
""",
                    timeout=10.0,
                )

    import asyncio

    asyncio.run(run_pulled())
    assert result is not None
    assert result.status == "ok"
    assert result.value == {
        "upper": "REDIS",
        "summary": "REDIS:local",
        "artifact": {"source": "local"},
        "deps": ["packaging"],
    }


def test_store_cli_rejects_clear_between_equivalent_redis_workspaces(tmp_path: Path) -> None:
    source = tmp_path / "source"
    write_operator_workspace(source)

    with FakeRedisServer() as redis:
        redis_args = ["--redis-prefix", "ops", "--workspace-id", "team-a"]
        run_store(
            "bootstrap",
            "--source",
            str(source),
            "--target",
            redis.url,
            "--type",
            "all",
            "--clear",
            *redis_args,
        )
        equivalent_url = redis.url.removesuffix("/0")
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "marionette.cli.store",
                "bootstrap",
                "--source",
                redis.url,
                "--target",
                equivalent_url,
                "--type",
                "all",
                "--clear",
                *redis_args,
            ],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        listed = run_store("list", "--target", redis.url, "--type", "all", *redis_args)

    assert completed.returncode != 0
    assert (
        "--clear cannot be used when source and target are the same workspace" in completed.stderr
    )
    assert json.loads(listed.stdout)["workflows"] == ["summarize"]


def test_store_cli_rejects_clear_between_redis_urls_with_equivalent_query_db(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    write_operator_workspace(source)

    with FakeRedisServer() as redis:
        redis_args = ["--redis-prefix", "ops", "--workspace-id", "team-a"]
        redis_db_one = redis.url.removesuffix("/0") + "/1"
        redis_db_one_query = redis.url.removesuffix("/0") + "?db=1"
        run_store(
            "bootstrap",
            "--source",
            str(source),
            "--target",
            redis_db_one,
            "--type",
            "all",
            "--clear",
            *redis_args,
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "marionette.cli.store",
                "bootstrap",
                "--source",
                redis_db_one,
                "--target",
                redis_db_one_query,
                "--type",
                "all",
                "--clear",
                *redis_args,
            ],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        listed = run_store("list", "--target", redis_db_one, "--type", "all", *redis_args)

    assert completed.returncode != 0
    assert (
        "--clear cannot be used when source and target are the same workspace" in completed.stderr
    )
    assert json.loads(listed.stdout)["workflows"] == ["summarize"]


def test_store_cli_redis_storage_identity_ignores_auth_credentials() -> None:
    assert _canonical_redis_url("redis://alice:one@localhost:6379/0") == _canonical_redis_url(
        "redis://bob:two@localhost:6379/0"
    )
    assert "alice" not in _canonical_redis_url("redis://alice:one@localhost:6379/0")


def test_store_cli_rejects_redis_tool_names_that_escape_destination(tmp_path: Path) -> None:
    dest = tmp_path / "dest"
    (dest / "workflows").mkdir(parents=True)

    with FakeRedisServer() as redis:
        storage = RedisStorage(url=redis.url, prefix="ops", workspace_id="team-a")
        storage.client.hset(
            f"{storage.key_prefix}:tools",
            "../workflows/escape.py",
            "async def run():\n    return 'bad'\n",
        )
        storage.close()
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "marionette.cli.store",
                "pull",
                "--target",
                redis.url,
                "--dest",
                str(dest),
                "--type",
                "tools",
                "--redis-prefix",
                "ops",
                "--workspace-id",
                "team-a",
            ],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    assert completed.returncode != 0
    assert "Invalid tool definition name" in completed.stderr
    assert not (dest / "workflows" / "escape.py").exists()


def test_store_cli_reports_stable_diff_for_added_removed_and_changed_items(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    write_operator_workspace(source)
    run_store(
        "bootstrap", "--source", str(source), "--target", str(target), "--type", "all", "--clear"
    )

    (source / "workflows" / "summarize.py").write_text(
        '''"""Changed workflow."""

async def run(prefix: str) -> str:
    return f"changed:{prefix}"
'''
    )
    (source / "workflows" / "new_workflow.py").write_text(
        "async def run() -> str:\n    return 'new'\n"
    )
    (target / "tools" / "text.yaml").unlink()
    FileStorage(target, layout="flat").dependency_store().add("attrs")

    diff = json.loads(
        run_store("diff", "--source", str(source), "--target", str(target), "--type", "all").stdout
    )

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
    (tools / "http.yml").write_text(
        "name: api\ntype: http\nbase_url: http://127.0.0.1\nendpoints: {}\n"
    )
    (tools / "mcp.json").write_text(
        json.dumps({"name": "clock", "type": "mcp", "session_factory": "myapp:create"})
    )

    bootstrapped = run_store(
        "bootstrap", "--source", str(source), "--target", str(target), "--type", "tools", "--clear"
    )
    listed = run_store("list", "--target", str(target), "--type", "tools")
    unchanged = run_store(
        "diff", "--source", str(source), "--target", str(target), "--type", "tools"
    )
    pulled_result = run_store(
        "pull", "--target", str(target), "--dest", str(pulled), "--type", "tools"
    )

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
    assert (
        "--clear cannot be used when source and target are the same workspace" in completed.stderr
    )
    assert (workspace / "workflows" / "summarize.py").exists()
    assert (workspace / "artifacts" / "reports" / "source.json").exists()


def test_store_cli_clear_removes_legacy_workflow_subdirectories(tmp_path: Path) -> None:
    source = tmp_path / "source"
    target = tmp_path / "target"
    write_operator_workspace(source)
    (target / "workflows" / "legacy").mkdir(parents=True)
    (target / "workflows" / "legacy" / "old.py").write_text("async def run():\n    return 'old'\n")

    run_store(
        "bootstrap",
        "--source",
        str(source),
        "--target",
        str(target),
        "--type",
        "workflows",
        "--clear",
    )

    assert not (target / "workflows" / "legacy").exists()
    assert (target / "workflows" / "summarize.py").exists()
