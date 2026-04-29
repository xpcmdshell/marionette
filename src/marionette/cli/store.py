from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from pathlib import Path
from pathlib import PurePosixPath
from typing import Any

from marionette import FileStorage
from marionette.tools import supported_tool_definition_paths
from marionette.workflows import Workflow


ITEM_TYPES = ("workflows", "artifacts", "deps", "tools")


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result = dispatch(args)
    except Exception as exc:
        parser.exit(1, f"{parser.prog}: error: {exc}\n")
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Operate on Marionette file/shared storage.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    bootstrap = subparsers.add_parser("bootstrap", help="Copy items from source workspace into target storage.")
    bootstrap.add_argument("--source", type=Path, required=True)
    bootstrap.add_argument("--target", type=Path, required=True)
    bootstrap.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    bootstrap.add_argument("--clear", action="store_true")

    list_ = subparsers.add_parser("list", help="List items in target storage.")
    list_.add_argument("--target", type=Path, required=True)
    list_.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")

    pull = subparsers.add_parser("pull", help="Export items from target storage to a local workspace.")
    pull.add_argument("--target", type=Path, required=True)
    pull.add_argument("--dest", type=Path, required=True)
    pull.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    pull.add_argument("--name", help="Optional single item name to pull.")

    diff = subparsers.add_parser("diff", help="Compare source workspace to target storage.")
    diff.add_argument("--source", type=Path, required=True)
    diff.add_argument("--target", type=Path, required=True)
    diff.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")

    return parser


def dispatch(args: argparse.Namespace) -> dict[str, Any]:
    types = _types(args.type)
    if args.command == "bootstrap":
        return bootstrap(args.source, args.target, types, clear=bool(args.clear))
    if args.command == "list":
        return list_items(args.target, types)
    if args.command == "pull":
        return pull(args.target, args.dest, types, name=args.name)
    if args.command == "diff":
        return diff(args.source, args.target, types)
    raise ValueError(f"unknown command: {args.command}")


def bootstrap(source: Path, target: Path, types: tuple[str, ...], *, clear: bool) -> dict[str, list[str]]:
    if clear and source.resolve() == target.resolve():
        raise ValueError("--clear cannot be used when source and target are the same workspace")
    source_storage = FileStorage(source, allow_runtime_deps=True, layout="flat")
    target_storage = FileStorage(target, allow_runtime_deps=True, layout="flat")
    if clear:
        _clear(target, target_storage, types)
    if "workflows" in types:
        for workflow in source_storage.workflow_store().list():
            target_storage.workflow_store().save(workflow)
    if "artifacts" in types:
        source_artifacts = source_storage.artifact_store()
        target_artifacts = target_storage.artifact_store()
        for artifact in source_artifacts.list():
            target_artifacts.save(
                artifact["name"],
                source_artifacts.load(artifact["name"]),
                description=str(artifact.get("description") or ""),
                metadata=dict(artifact.get("metadata") or {}),
            )
    if "deps" in types:
        for dep in source_storage.dependency_store().list():
            target_storage.dependency_store().add(dep)
    if "tools" in types:
        _copy_tools(source / "tools", target / "tools")
    return list_items(target, types)


def list_items(target: Path, types: tuple[str, ...]) -> dict[str, list[str]]:
    storage = FileStorage(target, allow_runtime_deps=True, layout="flat")
    result: dict[str, list[str]] = {}
    if "artifacts" in types:
        result["artifacts"] = sorted(artifact["name"] for artifact in storage.artifact_store().list())
    if "deps" in types:
        result["deps"] = storage.dependency_store().list()
    if "tools" in types:
        result["tools"] = _tool_names(target / "tools")
    if "workflows" in types:
        result["workflows"] = sorted(workflow.name for workflow in storage.workflow_store().list())
    return _ordered_result(result, types)


def pull(target: Path, dest: Path, types: tuple[str, ...], *, name: str | None = None) -> dict[str, list[str]]:
    target_storage = FileStorage(target, allow_runtime_deps=True, layout="flat")
    dest_storage = FileStorage(dest, allow_runtime_deps=True, layout="flat")
    if "workflows" in types:
        workflows = _select_workflows(target_storage.workflow_store().list(), name)
        for workflow in workflows:
            dest_storage.workflow_store().save(workflow)
    if "artifacts" in types:
        target_artifacts = target_storage.artifact_store()
        dest_artifacts = dest_storage.artifact_store()
        artifacts = target_artifacts.list() if name is None else [_require_artifact(target_artifacts, name)]
        for artifact in artifacts:
            dest_artifacts.save(
                artifact["name"],
                target_artifacts.load(artifact["name"]),
                description=str(artifact.get("description") or ""),
                metadata=dict(artifact.get("metadata") or {}),
            )
    if "deps" in types:
        deps = target_storage.dependency_store().list()
        if name is not None:
            deps = [dep for dep in deps if dep == name]
        for dep in deps:
            dest_storage.dependency_store().add(dep)
    if "tools" in types:
        _copy_tools(target / "tools", dest / "tools", only=name)
    return list_items(dest, types)


def diff(source: Path, target: Path, types: tuple[str, ...]) -> dict[str, dict[str, list[str]]]:
    result: dict[str, dict[str, list[str]]] = {}
    for item_type in types:
        source_items = _fingerprints(source, item_type)
        target_items = _fingerprints(target, item_type)
        result[item_type] = {
            "=": sorted(name for name in source_items.keys() & target_items.keys() if source_items[name] == target_items[name]),
            "+": sorted(target_items.keys() - source_items.keys()),
            "-": sorted(source_items.keys() - target_items.keys()),
            "~": sorted(name for name in source_items.keys() & target_items.keys() if source_items[name] != target_items[name]),
        }
    return _ordered_result(result, types)


def _clear(target: Path, storage: FileStorage, types: tuple[str, ...]) -> None:
    if "workflows" in types and storage.workflows_path.exists():
        shutil.rmtree(storage.workflows_path)
        storage.workflows_path.mkdir(parents=True, exist_ok=True)
    if "artifacts" in types and storage.artifacts_path.exists():
        shutil.rmtree(storage.artifacts_path)
        storage.artifacts_path.mkdir(parents=True, exist_ok=True)
    if "deps" in types:
        storage.dependency_store().clear()
    if "tools" in types and (target / "tools").exists():
        shutil.rmtree(target / "tools")


def _types(value: str) -> tuple[str, ...]:
    return ITEM_TYPES if value == "all" else (value,)


def _ordered_result(value: dict[str, Any], types: tuple[str, ...]) -> dict[str, Any]:
    return {item_type: value[item_type] for item_type in ITEM_TYPES if item_type in types and item_type in value}


def _copy_tools(source: Path, dest: Path, *, only: str | None = None) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for path in supported_tool_definition_paths(source):
        if only is not None and path.name != only:
            continue
        shutil.copy2(path, dest / path.name)


def _tool_names(path: Path) -> list[str]:
    return [item.name for item in supported_tool_definition_paths(path)]


def _select_workflows(workflows: list[Workflow], name: str | None) -> list[Workflow]:
    if name is None:
        return workflows
    return [workflow for workflow in workflows if workflow.name == name]


def _require_artifact(artifact_store: Any, name: str) -> dict[str, Any]:
    _validate_item_name(name)
    artifact = artifact_store.get(name)
    if artifact is None:
        raise FileNotFoundError(f"Artifact not found: {name}")
    return artifact


def _validate_item_name(name: str) -> None:
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Artifact path escapes storage root: {name!r}")


def _fingerprints(root: Path, item_type: str) -> dict[str, str]:
    storage = FileStorage(root, allow_runtime_deps=True, layout="flat")
    if item_type == "workflows":
        return {
            workflow.name: _hash_text(workflow.source)
            for workflow in storage.workflow_store().list()
        }
    if item_type == "artifacts":
        artifact_store = storage.artifact_store()
        return {
            artifact["name"]: _hash_jsonable(artifact_store.load(artifact["name"]))
            for artifact in artifact_store.list()
        }
    if item_type == "deps":
        return {dep: _hash_text(dep) for dep in storage.dependency_store().list()}
    if item_type == "tools":
        tools_path = root / "tools"
        return {path.name: _hash_text(path.read_text()) for path in supported_tool_definition_paths(tools_path)}
    raise ValueError(f"unknown item type: {item_type}")


def _hash_text(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _hash_jsonable(value: Any) -> str:
    if isinstance(value, bytes):
        data = value
    else:
        data = json.dumps(value, sort_keys=True, default=str).encode()
    return hashlib.sha256(data).hexdigest()


if __name__ == "__main__":
    main()
