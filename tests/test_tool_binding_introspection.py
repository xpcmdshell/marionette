from __future__ import annotations

import inspect
import json
import sys
from pathlib import Path

import pytest

from marionette import CLICommand, CLIToolProvider, CodeRuntime, LocalSubprocessExecutor, PythonToolProvider, load_tool_providers


@pytest.mark.asyncio
async def test_local_generated_tool_binding_has_signature_and_docstring(tmp_path: Path) -> None:
    script = tmp_path / "echo.py"
    script.write_text(
        """
from __future__ import annotations

import json
import sys

print(json.dumps({"argv": sys.argv[1:]}))
""".strip()
    )
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    (tools_path / "grep.yaml").write_text(
        f"""
name: grep
type: cli
command:
  - {json.dumps(sys.executable)}
  - {json.dumps(str(script))}
schema:
  options:
    ignore_case:
      type: boolean
      short: i
  positional:
    - name: pattern
      required: true
recipes:
  text:
    description: Search text in files
    params:
      pattern: {{}}
      ignore_case:
        default: false
""".strip()
    )
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        tools=load_tool_providers(tools_path),
    )

    async with runtime:
        result = await runtime.run(
            """
import inspect
{
    "signature": str(inspect.signature(tools.grep.text)),
    "doc": inspect.getdoc(tools.grep.text),
}
""",
            timeout=20.0,
        )

    assert result.status == "ok"
    assert result.value["signature"] == "(pattern, ignore_case=None)"
    assert "Search text in files" in result.value["doc"]
    assert "Equivalent: await tools.call('grep.text', ...)" in result.value["doc"]


@pytest.mark.asyncio
async def test_tool_binding_names_are_validated_before_interpreter_start(tmp_path: Path) -> None:
    invalid_namespace = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "bad-namespace", venv="none"),
        tools=[PythonToolProvider(namespace="bad-name", functions={"ok": lambda: "ok"})],
    )
    with pytest.raises(ValueError, match="valid Python identifier"):
        await invalid_namespace.start()

    invalid_method = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "bad-method", venv="none"),
        tools=[PythonToolProvider(namespace="valid", functions={"list": lambda: "bad"})],
    )
    with pytest.raises(ValueError, match="reserved"):
        await invalid_method.start()

    invalid_parameter = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "bad-parameter", venv="none"),
        tools=[
            CLIToolProvider(
                namespace="valid",
                commands={"ok": CLICommand(argv=[sys.executable, "-c", ""], parameters=("bad-param",))},
            )
        ],
    )
    with pytest.raises(ValueError, match="invalid parameter"):
        await invalid_parameter.start()

    reserved_parameter = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "reserved-parameter", venv="none"),
        tools=[
            CLIToolProvider(
                namespace="valid",
                commands={"ok": CLICommand(argv=[sys.executable, "-c", ""], parameters=("self",))},
            )
        ],
    )
    with pytest.raises(ValueError, match="invalid parameter"):
        await reserved_parameter.start()
