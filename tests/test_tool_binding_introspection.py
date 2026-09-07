from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from marionette import (
    CLICommand,
    CLIToolProvider,
    LocalPython,
    PythonToolProvider,
    Runtime,
    load_tool_providers,
)


@pytest.mark.asyncio
async def test_local_generated_tool_binding_invokes_command_with_defaults_and_none(
    tmp_path: Path,
) -> None:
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
    runtime = Runtime(tools=load_tool_providers(tools_path))

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run(
                """
default_value = await tools.grep.text(pattern="Needle")
none_value = await tools.grep.text(pattern="Needle", ignore_case=None)
enabled_value = await tools.grep.text(pattern="Needle", ignore_case=True)
{"default": default_value, "none": none_value, "enabled": enabled_value}
""",
                timeout=20.0,
            )

    assert result.status == "ok"
    assert result.value["default"] == {"argv": ["Needle"]}
    assert result.value["none"] == {"argv": ["Needle"]}
    assert result.value["enabled"] == {"argv": ["-i", "Needle"]}


@pytest.mark.asyncio
async def test_tool_binding_names_are_validated_before_interpreter_start(tmp_path: Path) -> None:
    invalid_namespace = Runtime(
        tools=[PythonToolProvider(namespace="bad-name", functions={"ok": lambda: "ok"})],
    )
    with pytest.raises(ValueError, match="valid Python identifier"):
        await invalid_namespace.start()

    invalid_method = Runtime(
        tools=[PythonToolProvider(namespace="valid", functions={"list": lambda: "bad"})],
    )
    with pytest.raises(ValueError, match="reserved"):
        await invalid_method.start()

    invalid_parameter = Runtime(
        tools=[
            CLIToolProvider(
                namespace="valid",
                commands={
                    "ok": CLICommand(argv=[sys.executable, "-c", ""], parameters=("bad-param",))
                },
            )
        ],
    )
    with pytest.raises(ValueError, match="invalid parameter"):
        await invalid_parameter.start()

    reserved_parameter = Runtime(
        tools=[
            CLIToolProvider(
                namespace="valid",
                commands={"ok": CLICommand(argv=[sys.executable, "-c", ""], parameters=("self",))},
            )
        ],
    )
    with pytest.raises(ValueError, match="invalid parameter"):
        await reserved_parameter.start()
