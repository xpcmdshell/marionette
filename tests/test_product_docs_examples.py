from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


def test_quickstart_example_runs_local_workspace_flow(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "examples/quickstart.py",
            "--workspace",
            str(tmp_path / ".marionette"),
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    payload = json.loads(completed.stdout)
    assert payload == {
        "artifact": {"slug": "hello-docs", "workflow": "quickstart:hello-docs"},
        "deps": ["packaging"],
        "slug": "hello-docs",
        "workflow": "quickstart:hello-docs",
    }


def test_production_policy_example_runs_and_returns_audit_evidence(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "examples/production_policy.py",
            "--workspace",
            str(tmp_path / ".marionette"),
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    payload = json.loads(completed.stdout)
    assert payload["allowed"] == "public:status"
    assert payload["denied_status"] == "error"
    assert payload["audit_kinds"] == ["tool.policy.allowed", "tool.call.completed", "tool.policy.denied"]
    assert payload["denied_rule"] == "no-secrets"


def test_readme_documents_only_tested_product_paths() -> None:
    readme = Path("README.md").read_text()

    expected_fragments = [
        "CodeRuntime.from_base",
        "CodeRuntime.sandboxed",
        "marionette-mcp --base",
        "marionette-store bootstrap",
        "--target redis://localhost:6379/0",
        "--redis-prefix shared",
        "--workspace-id team-a",
        "marionette-satellite serve",
        "--tools .marionette/tools",
        "await tools.text.slugify",
        "type: http",
        "endpoints:",
        "type: mcp",
        "session_factory:",
        'auth_token=os.environ["MARIONETTE_AUTH_TOKEN"]',
        "policy_middleware",
        "boundary_policy_middleware",
        "code execution, tools, artifacts, workflows, and dependency mutations",
        "examples/quickstart.py",
        "examples/production_policy.py",
        "examples/copilot_sdk_agent/agent.py --smoke --satellite",
        "--serve-satellite",
        "--satellite-url http://127.0.0.1:8765",
        "--redis-url redis://localhost:6379/0",
        "MARIONETTE_REDIS_URL",
        "await deps.status()",
        "requirements.lock.json",
        "diagnostics",
        "copilot-container-demo",
        "how strongly raw file, network, and command access is isolated depends on the selected executor",
        "Deno/Pyodide is the local sandbox path",
        "not a hard adversarial sandbox",
    ]
    for fragment in expected_fragments:
        assert fragment in readme


def test_documented_cli_entrypoints_have_help() -> None:
    for module in ("marionette.cli.mcp", "marionette.cli.store", "marionette.cli.satellite"):
        completed = subprocess.run(
            [sys.executable, "-m", module, "--help"],
            check=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert "usage:" in completed.stdout
