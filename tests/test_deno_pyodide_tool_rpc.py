from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from marionette import CodeRuntime, DenoPyodideExecutor, PythonToolProvider, Sandbox


def add(a: int, b: int) -> int:
    return a + b


@pytest.mark.asyncio
async def test_sandboxed_python_calls_host_tool_through_generated_binding(tmp_path: Path) -> None:
    observed_calls: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed_calls.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(
            deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
            deno_dir=tmp_path / "deno-cache",
        ),
        sandbox=Sandbox.locked(),
        tools=[PythonToolProvider(namespace="math", functions={"add": add})],
        middleware=[audit_middleware],
    )

    async with runtime:
        result = await runtime.run(
            """
value = await tools.math.add(a=20, b=22)
value
""",
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == 42
    assert observed_calls == [("math.add", {"a": 20, "b": 22}, "interpreter")]
