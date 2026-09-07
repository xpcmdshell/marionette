from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from marionette.tools import ToolRegistry, load_tool_providers


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result = asyncio.run(dispatch(args))
    except Exception as exc:
        parser.exit(1, f"{parser.prog}: error: {exc}\n")
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate and inspect Marionette declarative tool definitions."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    validate = subparsers.add_parser(
        "validate", help="Validate tool definitions and print generated bindings."
    )
    validate.add_argument("path", type=Path)

    inspect_ = subparsers.add_parser(
        "inspect", help="Inspect tool definitions with full callable metadata."
    )
    inspect_.add_argument("path", type=Path)

    return parser


async def dispatch(args: argparse.Namespace) -> dict[str, Any]:
    if args.command == "validate":
        manifest = await _manifest(Path(args.path))
        return {
            "status": "ok",
            "bindings": _bindings(manifest),
            "namespaces": _namespaces(manifest),
        }
    if args.command == "inspect":
        manifest = await _manifest(Path(args.path))
        return {
            "status": "ok",
            "bindings": _bindings(manifest),
            "namespaces": _namespaces(manifest),
            "tools": manifest["tools"],
        }
    raise ValueError(f"unknown command: {args.command}")


async def _manifest(path: Path) -> dict[str, Any]:
    registry = ToolRegistry(load_tool_providers(path), ())
    try:
        return await registry.manifest()
    finally:
        await registry.close()


def _bindings(manifest: dict[str, Any]) -> list[str]:
    return sorted(str(tool["name"]) for tool in manifest.get("tools") or [])


def _namespaces(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = {}
    for tool in manifest.get("tools") or []:
        namespace = str(tool["name"]).rsplit(".", 1)[0]
        group = grouped.setdefault(
            namespace,
            {
                "name": namespace,
                "description": str(tool.get("namespace_description") or ""),
                "bindings": [],
                "tags": [],
            },
        )
        group["bindings"].append(str(tool["name"]))
        for tag in list(tool.get("tags") or []):
            if tag not in group["tags"]:
                group["tags"].append(str(tag))
    return [
        {
            "name": group["name"],
            "description": group["description"],
            "bindings": sorted(group["bindings"]),
            "tags": group["tags"],
        }
        for group in (grouped[name] for name in sorted(grouped))
    ]


if __name__ == "__main__":
    main()
