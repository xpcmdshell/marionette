from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import yaml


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


def test_hosted_deployment_example_assets_are_smoke_validated() -> None:
    root = Path("examples/hosted_deployment")
    dockerfile = (root / "Dockerfile").read_text()
    compose = yaml.safe_load((root / "compose.yaml").read_text())
    readme = (root / "README.md").read_text()

    assert "marionette-satellite" in dockerfile
    assert "MARIONETTE_AUTH_TOKEN" in dockerfile
    assert "MARIONETTE_REDIS_URL" in dockerfile
    assert "HEALTHCHECK" in dockerfile
    assert set(compose["services"]) >= {"redis", "satellite"}
    assert "MARIONETTE_REDIS_URL=redis://redis:6379/0" in compose["services"]["satellite"]["environment"]
    assert "MARIONETTE_AUTH_TOKEN" in "\n".join(compose["services"]["satellite"]["environment"])
    assert "ports" not in compose["services"]["redis"]
    assert "http://127.0.0.1:8080/health" in readme

    completed = subprocess.run(
        [
            sys.executable,
            "examples/hosted_deployment/smoke.py",
            "--auth-token",
            "test-token",
            "--redis-url",
            "redis://localhost:6379/0",
            "--image",
            "marionette-satellite:local",
            "--workspace-id",
            "hosted-demo",
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    payload = json.loads(completed.stdout)

    assert payload["environment"]["MARIONETTE_AUTH_TOKEN"] == "<redacted>"
    assert payload["environment"]["MARIONETTE_AUTH_TOKEN_CONFIGURED"] is True
    assert payload["environment"]["MARIONETTE_REDIS_URL"] == "redis://localhost:6379/0"
    assert payload["environment"]["MARIONETTE_WORKSPACE_ID"] == "hosted-demo"
    assert payload["healthcheck_url"] == "http://127.0.0.1:8080/health"
    assert payload["satellite_command"] == [
        "marionette-satellite",
        "serve",
        "--host",
        "0.0.0.0",
        "--port",
        "8080",
        "--redis-url",
        "redis://localhost:6379/0",
        "--workspace-id",
        "hosted-demo",
        "--venv",
        "managed",
    ]
    assert payload["client_probe"]["auth_token_configured"] is True
    assert "test-token" not in completed.stdout

    secret_url_smoke = subprocess.run(
        [
            sys.executable,
            "examples/hosted_deployment/smoke.py",
            "--auth-token",
            "secret-token",
            "--redis-url",
            "redis://user:secret-pass@localhost:6379/0",
            "--image",
            "marionette-satellite:local",
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert "secret-token" not in secret_url_smoke.stdout
    assert "secret-pass" not in secret_url_smoke.stdout
    assert "<redacted>@localhost:6379" in secret_url_smoke.stdout


def test_readme_documents_only_tested_product_paths() -> None:
    readme = Path("README.md").read_text()

    expected_fragments = [
        "CodeRuntime.from_base",
        "CodeRuntime.sandboxed",
        "CodeRuntime.remote",
        "marionette-mcp --base",
        "marionette-store list file://.marionette",
        "marionette-store diff file://.marionette redis://localhost:6379/0",
        "marionette-store pull redis://localhost:6379/0 file://review-copy",
        "marionette-satellite serve",
        "marionette-tools validate",
        "marionette-tools inspect",
        "await tools.text.slugify",
        "await tools.grep.search",
        "type: cli",
        "schema:",
        "positional:",
        "type: http",
        "auth:",
        "GITHUB_TOKEN",
        "in: path",
        "endpoints:",
        "type: mcp",
        "transport: stdio",
        "streamable_http",
        "${EXA_API_KEY}",
        "auth_token=\"change-me\"",
        "Production Policy and Audit",
        "Tool calls and host-mediated runtime actions can pass through middleware",
        "examples/quickstart.py",
        "examples/production_policy.py",
        "examples/copilot_sdk_agent/",
        "examples/hosted_deployment/",
        "Generated tool bindings are mediated by the host runtime",
        "CLI tools are executed without shell interpolation",
        "Environment-backed secrets are resolved before tool exposure",
        "Local subprocess execution is for trusted automation",
        "Deno/Pyodide is the local sandbox path",
        "Remote/container satellites provide stronger deployment isolation",
        "artifacts, workflows, dependencies, and vector caches persist",
        "not a hard adversarial sandbox",
    ]
    for fragment in expected_fragments:
        assert fragment in readme


def test_documented_cli_entrypoints_have_help() -> None:
    for module in ("marionette.cli.mcp", "marionette.cli.store", "marionette.cli.satellite", "marionette.cli.tools"):
        completed = subprocess.run(
            [sys.executable, "-m", module, "--help"],
            check=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert "usage:" in completed.stdout
