from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from marionette import LocalPython, Runtime


TOOL_DEFINITION = """
name: text
description: Text helpers
command:
  - {python}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug
    params:
      text: {{}}
""".format(python=sys.executable).lstrip()


WORKFLOW_SOURCE = '''"""Format a report slug."""

async def run(slug: str) -> str:
    return f"quickstart:{slug}"
'''


CODE = """
slug = await tools.text.slugify(text="Hello Docs")
await workflows.create(
    name="format_report",
    source=WORKFLOW_SOURCE,
    description="Format a quickstart report slug",
    tags=["example"],
)
workflow = await workflows.format_report(slug=slug)
await artifacts.save("quickstart.json", {"slug": slug, "workflow": workflow})
{
    "slug": slug,
    "workflow": workflow,
    "artifact": await artifacts.load("quickstart.json"),
    "deps": await deps.list(),
}
"""


def seed_workspace(workspace: Path) -> None:
    """Create only the declarative input used by this example."""
    (workspace / "tools").mkdir(parents=True, exist_ok=True)
    (workspace / "requirements.txt").write_text("packaging\n")
    (workspace / "tools" / "text.yaml").write_text(TOOL_DEFINITION)


async def run(workspace: Path) -> dict[str, object]:
    seed_workspace(workspace)
    runtime = Runtime.from_base(workspace, allow_runtime_deps=False)
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=workspace / "work", venv="none"),
            timeout=10,
        ) as session:
            result = await session.run(CODE.replace("WORKFLOW_SOURCE", repr(WORKFLOW_SOURCE)))

    if result.status != "ok":
        message = result.error.message if result.error else "quickstart failed"
        raise RuntimeError(message)
    if not isinstance(result.value, dict):
        raise TypeError("quickstart result must be a mapping")
    return dict(result.value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Marionette local quickstart.")
    parser.add_argument("--workspace", type=Path, default=Path(".marionette"))
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.workspace)), sort_keys=True))


if __name__ == "__main__":
    main()
