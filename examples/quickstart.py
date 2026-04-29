from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from marionette import CodeRuntime


def seed_workspace(workspace: Path) -> None:
    (workspace / "tools").mkdir(parents=True, exist_ok=True)
    (workspace / "workflows").mkdir(parents=True, exist_ok=True)
    (workspace / "requirements.txt").write_text("packaging\n")
    (workspace / "tools" / "text.yaml").write_text(
        f"""
name: text
description: Text helpers
command:
  - {sys.executable}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug
    params:
      text: {{}}
""".lstrip()
    )
    (workspace / "workflows" / "format_report.py").write_text(
        '''"""Format a report slug."""

async def run(slug: str) -> str:
    return f"quickstart:{slug}"
'''
    )


async def run(workspace: Path) -> dict[str, object]:
    seed_workspace(workspace)
    runtime = CodeRuntime.from_base(workspace, venv="none", allow_runtime_deps=False)
    async with runtime:
        result = await runtime.run(
            '''
slug = await tools.text.slugify(text="Hello Docs")
workflow = await workflows.format_report(slug=slug)
await artifacts.save("quickstart.json", {"slug": slug, "workflow": workflow})
{"slug": slug, "workflow": workflow, "artifact": await artifacts.load("quickstart.json"), "deps": await deps.list()}
''',
            timeout=10.0,
        )
    if result.status != "ok":
        raise RuntimeError(result.error.message if result.error else "quickstart failed")
    return dict(result.value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Marionette local quickstart.")
    parser.add_argument("--workspace", type=Path, default=Path(".marionette"))
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.workspace)), sort_keys=True))


if __name__ == "__main__":
    main()
