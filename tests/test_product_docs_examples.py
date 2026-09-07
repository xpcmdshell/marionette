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
    assert payload["denied_status"] == "error"
    assert payload["denied_error_kind"] == "policy_denied"
    assert payload["audit_kinds"] == [
        "tool.policy.allowed",
        "tool.call.completed",
        "tool.policy.denied",
    ]
    assert payload["denied_rule"] == "no-secrets"
