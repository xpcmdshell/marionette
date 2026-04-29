from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from marionette import FileStorage


def test_copilot_sdk_example_smoke_path_exercises_marionette_features(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    script = Path("examples/copilot_sdk_agent/agent.py")
    completed = subprocess.run(
        [
            sys.executable,
            str(script),
            "--smoke",
            "--satellite",
            "--workspace",
            str(workspace),
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )

    report = json.loads(completed.stdout)
    assert report["worst_service"] == "checkout"
    assert report["total_minutes_by_service"] == {"checkout": 93, "search": 25}
    assert report["runbook_owner"] == "payments-platform"
    assert report["workflow_result"] == {"service": "checkout", "count": 3, "minutes": 93, "sev1": 2}
    assert report["artifacts"] == ["checkout-incident-digest-raw.json", "checkout-incident-digest-report.json"]
    assert report["configured_deps"] == ["packaging"]
    assert "run.completed" in report["marionette_event_kinds"]
    assert {entry["tool"] for entry in report["audit_log"]} >= {
        "incidents.fetch_recent",
        "runbooks.get",
        "text.slugify",
    }

    storage = FileStorage(workspace / "storage", workspace_id="copilot-sdk-agent")
    assert {artifact["name"] for artifact in storage.artifact_store().list()} == set(report["artifacts"])
    assert storage.artifact_store().load("checkout-incident-digest-report.json")["workflow_result"] == {
        "service": "checkout",
        "count": 3,
        "minutes": 93,
        "sev1": 2,
    }
    assert [workflow["name"] for workflow in storage.workflow_library().list()] == ["incident_digest"]
