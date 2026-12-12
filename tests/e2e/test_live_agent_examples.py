"""Run the same paid commands as a developer following the examples guide."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.e2e


@pytest.mark.parametrize(
    "example", ["deep_agents", "pydantic_agent", "openai_agent", "react", "copilot_agent"]
)
def test_model_resolves_on_call_handoff(example: str) -> None:
    flag = "MARIONETTE_RUN_COPILOT_E2E" if example == "copilot_agent" else "MARIONETTE_RUN_LLM_E2E"
    if os.environ.get(flag) != "1":
        pytest.skip(f"Set {flag}=1 to run billable agent examples")
    script = Path("examples/agents") / f"{example}.py"
    run = subprocess.run(
        [sys.executable, str(script)], check=True, text=True, stdout=subprocess.PIPE
    )
    print(run.stdout)
    assert "payments" in run.stdout.lower()
    assert "51" in run.stdout
