from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import parse_qs, urlparse

from marionette import FileStorage, RedisStorage
from marionette.tools import TOOL_DEFINITION_SUFFIXES, supported_tool_definition_paths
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

    bootstrap = subparsers.add_parser(
        "bootstrap", help="Copy items from source workspace into target storage."
    )
    bootstrap.add_argument("--source", required=True)
    bootstrap.add_argument("--target", required=True)
    bootstrap.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    bootstrap.add_argument("--clear", action="store_true")
    _add_shared_storage_flags(bootstrap)

    list_ = subparsers.add_parser("list", help="List items in target storage.")
    list_.add_argument("--target", required=True)
    list_.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    _add_shared_storage_flags(list_)

    pull = subparsers.add_parser(
        "pull", help="Export items from target storage to a local workspace."
    )
    pull.add_argument("--target", required=True)
    pull.add_argument("--dest", type=Path, required=True)
    pull.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    pull.add_argument("--name", help="Optional single item name to pull.")
    _add_shared_storage_flags(pull)

    diff = subparsers.add_parser("diff", help="Compare source workspace to target storage.")
    diff.add_argument("--source", required=True)
    diff.add_argument("--target", required=True)
    diff.add_argument("--type", choices=(*ITEM_TYPES, "all"), default="workflows")
    _add_shared_storage_flags(diff)

    return parser


@dataclass(frozen=True, slots=True)
class StoreLocation:
    raw: str
    storage: Any
    file_root: Path | None = None

    @property
    def identity(self) -> tuple[str, str, str]:
        if self.file_root is not None:
            return ("file", str(self.file_root.resolve()), "default")
        return (
            "redis",
            _canonical_redis_url(self.raw),
            f"{self.storage.prefix}:{self.storage.workspace_id}",
        )


def dispatch(args: argparse.Namespace) -> dict[str, Any]:
    types = _types(args.type)
    if args.command == "bootstrap":
        return bootstrap(
            args.source,
            args.target,
            types,
            clear=bool(args.clear),
            redis_prefix=args.redis_prefix,
            workspace_id=args.workspace_id,
        )
    if args.command == "list":
        return list_items(
            args.target, types, redis_prefix=args.redis_prefix, workspace_id=args.workspace_id
        )
    if args.command == "pull":
        return pull(
            args.target,
            args.dest,
            types,
            name=args.name,
            redis_prefix=args.redis_prefix,
            workspace_id=args.workspace_id,
        )
    if args.command == "diff":
        return diff(
            args.source,
            args.target,
            types,
            redis_prefix=args.redis_prefix,
            workspace_id=args.workspace_id,
        )
    raise ValueError(f"unknown command: {args.command}")


def bootstrap(
    source: str,
    target: str,
    types: tuple[str, ...],
    *,
    clear: bool,
    redis_prefix: str,
    workspace_id: str,
) -> dict[str, list[str]]:
    source_location = _open_location(source, redis_prefix=redis_prefix, workspace_id=workspace_id)
    target_location = _open_location(target, redis_prefix=redis_prefix, workspace_id=workspace_id)
    if clear and source_location.identity == target_location.identity:
        raise ValueError("--clear cannot be used when source and target are the same workspace")
    if clear:
        _clear(target_location, types)
    if "workflows" in types:
        for workflow in source_location.storage.workflow_store().list():
            target_location.storage.workflow_store().save(workflow)
    if "artifacts" in types:
        source_artifacts = source_location.storage.artifact_store()
        target_artifacts = target_location.storage.artifact_store()
        for artifact in source_artifacts.list():
            target_artifacts.save(
                artifact["name"],
                source_artifacts.load(artifact["name"]),
                description=str(artifact.get("description") or ""),
                metadata=dict(artifact.get("metadata") or {}),
            )
    if "deps" in types:
        for dep in source_location.storage.dependency_store().list():
            target_location.storage.dependency_store().add(dep)
    if "tools" in types:
        _copy_tools(source_location, target_location)
    return list_items(target, types, redis_prefix=redis_prefix, workspace_id=workspace_id)


def list_items(
    target: str, types: tuple[str, ...], *, redis_prefix: str, workspace_id: str
) -> dict[str, list[str]]:
    location = _open_location(target, redis_prefix=redis_prefix, workspace_id=workspace_id)
    storage = location.storage
    result: dict[str, list[str]] = {}
    if "artifacts" in types:
        result["artifacts"] = sorted(
            artifact["name"] for artifact in storage.artifact_store().list()
        )
    if "deps" in types:
        result["deps"] = storage.dependency_store().list()
    if "tools" in types:
        result["tools"] = _tool_names(location)
    if "workflows" in types:
        result["workflows"] = sorted(workflow.name for workflow in storage.workflow_store().list())
    return _ordered_result(result, types)


def pull(
    target: str,
    dest: Path,
    types: tuple[str, ...],
    *,
    name: str | None = None,
    redis_prefix: str,
    workspace_id: str,
) -> dict[str, list[str]]:
    target_location = _open_location(target, redis_prefix=redis_prefix, workspace_id=workspace_id)
    target_storage = target_location.storage
    dest_storage = FileStorage(dest, allow_runtime_deps=True, layout="flat")
    dest_location = StoreLocation(raw=str(dest), storage=dest_storage, file_root=dest.resolve())
    if "workflows" in types:
        workflows = _select_workflows(target_storage.workflow_store().list(), name)
        for workflow in workflows:
            dest_storage.workflow_store().save(workflow)
    if "artifacts" in types:
        target_artifacts = target_storage.artifact_store()
        dest_artifacts = dest_storage.artifact_store()
        artifacts = (
            target_artifacts.list() if name is None else [_require_artifact(target_artifacts, name)]
        )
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
        _copy_tools(target_location, dest_location, only=name)
    return list_items(str(dest), types, redis_prefix=redis_prefix, workspace_id=workspace_id)


def diff(
    source: str,
    target: str,
    types: tuple[str, ...],
    *,
    redis_prefix: str,
    workspace_id: str,
) -> dict[str, dict[str, list[str]]]:
    source_location = _open_location(source, redis_prefix=redis_prefix, workspace_id=workspace_id)
    target_location = _open_location(target, redis_prefix=redis_prefix, workspace_id=workspace_id)
    result: dict[str, dict[str, list[str]]] = {}
    for item_type in types:
        source_items = _fingerprints(source_location, item_type)
        target_items = _fingerprints(target_location, item_type)
        result[item_type] = {
            "=": sorted(
                name
                for name in source_items.keys() & target_items.keys()
                if source_items[name] == target_items[name]
            ),
            "+": sorted(target_items.keys() - source_items.keys()),
            "-": sorted(source_items.keys() - target_items.keys()),
            "~": sorted(
                name
                for name in source_items.keys() & target_items.keys()
                if source_items[name] != target_items[name]
            ),
        }
    return _ordered_result(result, types)


def _add_shared_storage_flags(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--redis-prefix",
        default="marionette",
        help="Redis key prefix for redis:// sources or targets.",
    )
    parser.add_argument(
        "--workspace-id", default="default", help="Workspace ID for redis:// sources or targets."
    )


def _open_location(value: str | Path, *, redis_prefix: str, workspace_id: str) -> StoreLocation:
    raw = str(value)
    if raw.startswith(("redis://", "rediss://")):
        return StoreLocation(
            raw=raw,
            storage=RedisStorage(
                url=raw, prefix=redis_prefix, workspace_id=workspace_id, allow_runtime_deps=True
            ),
            file_root=None,
        )
    root = Path(raw)
    return StoreLocation(
        raw=raw,
        storage=FileStorage(root, allow_runtime_deps=True, layout="flat"),
        file_root=root.resolve(),
    )


def _clear(location: StoreLocation, types: tuple[str, ...]) -> None:
    storage = location.storage
    if location.file_root is not None and "workflows" in types and storage.workflows_path.exists():
        shutil.rmtree(storage.workflows_path)
        storage.workflows_path.mkdir(parents=True, exist_ok=True)
    elif "workflows" in types:
        for workflow in storage.workflow_store().list():
            storage.workflow_store().delete(workflow.name)
    if location.file_root is not None and "artifacts" in types and storage.artifacts_path.exists():
        shutil.rmtree(storage.artifacts_path)
        storage.artifacts_path.mkdir(parents=True, exist_ok=True)
    elif "artifacts" in types:
        for artifact in storage.artifact_store().list():
            storage.artifact_store().delete(artifact["name"])
    if "deps" in types:
        storage.dependency_store().clear()
    if "tools" in types:
        if location.file_root is not None and (location.file_root / "tools").exists():
            shutil.rmtree(location.file_root / "tools")
        elif location.file_root is None:
            _redis_client(location).delete(_redis_tools_key(location))


def _types(value: str) -> tuple[str, ...]:
    return ITEM_TYPES if value == "all" else (value,)


def _ordered_result(value: dict[str, Any], types: tuple[str, ...]) -> dict[str, Any]:
    return {
        item_type: value[item_type]
        for item_type in ITEM_TYPES
        if item_type in types and item_type in value
    }


def _copy_tools(source: StoreLocation, dest: StoreLocation, *, only: str | None = None) -> None:
    for tool_name in _tool_names(source):
        if only is not None and tool_name != only:
            continue
        content = _load_tool_content(source, tool_name)
        _save_tool_content(dest, tool_name, content)


def _tool_names(location: StoreLocation) -> list[str]:
    if location.file_root is not None:
        return [item.name for item in supported_tool_definition_paths(location.file_root / "tools")]
    return sorted(
        _validate_tool_definition_name(name)
        for name in map(_text, _redis_client(location).hkeys(_redis_tools_key(location)))
    )


def _load_tool_content(location: StoreLocation, name: str) -> str:
    name = _validate_tool_definition_name(name)
    if location.file_root is not None:
        return (location.file_root / "tools" / name).read_text()
    raw = _redis_client(location).hget(_redis_tools_key(location), name)
    if raw is None:
        raise FileNotFoundError(f"Tool definition not found: {name}")
    return _text(raw)


def _save_tool_content(location: StoreLocation, name: str, content: str) -> None:
    name = _validate_tool_definition_name(name)
    if location.file_root is not None:
        tools_path = location.file_root / "tools"
        tools_path.mkdir(parents=True, exist_ok=True)
        (tools_path / name).write_text(content)
        return
    _redis_client(location).hset(_redis_tools_key(location), name, content)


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


def _fingerprints(location: StoreLocation, item_type: str) -> dict[str, str]:
    storage = location.storage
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
        return {
            name: _hash_text(_load_tool_content(location, name)) for name in _tool_names(location)
        }
    raise ValueError(f"unknown item type: {item_type}")


def _hash_text(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _hash_jsonable(value: Any) -> str:
    if isinstance(value, bytes):
        data = value
    else:
        data = json.dumps(value, sort_keys=True, default=str).encode()
    return hashlib.sha256(data).hexdigest()


def _canonical_redis_url(raw: str) -> str:
    parsed = urlparse(raw)
    host = (parsed.hostname or "localhost").lower()
    port = parsed.port or 6379
    query_db = parse_qs(parsed.query).get("db", [])
    db = query_db[-1] if query_db else parsed.path.lstrip("/") or "0"
    with contextlib.suppress(ValueError):
        db = str(int(db))
    return f"{parsed.scheme}://{host}:{port}/{db}"


def _validate_tool_definition_name(name: str) -> str:
    posix = PurePosixPath(name)
    local = Path(name)
    if (
        posix.is_absolute()
        or local.is_absolute()
        or posix.name != name
        or local.name != name
        or name in {"", ".", ".."}
        or posix.suffix not in TOOL_DEFINITION_SUFFIXES
    ):
        raise ValueError(f"Invalid tool definition name: {name!r}")
    return name


def _redis_tools_key(location: StoreLocation) -> str:
    return f"{location.storage.key_prefix}:tools"


def _redis_client(location: StoreLocation) -> Any:
    return location.storage.client


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


if __name__ == "__main__":
    main()
