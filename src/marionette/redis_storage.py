from __future__ import annotations

import base64
import builtins
import json
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Literal

from marionette.approvals import (
    ApprovalRequest,
    ApprovalStatus,
    _context_matches,
    _is_expired,
)
from marionette.artifacts import Artifact
from marionette.dependencies import (
    DependencyManager,
    _dependency_metadata,
    _hash_packages,
    _normalize_package_spec,
    _package_base_name,
)
from marionette.guest import decode_wire, encode_wire
from marionette.storage import _validate_workspace_id
from marionette.workflows import (
    Workflow,
    WorkflowChange,
    WorkflowLibrary,
    WorkflowSearch,
    _checked_replacement,
)


@dataclass(frozen=True, slots=True)
class RedisStorage:
    client: Any | None = None
    url: str | None = None
    prefix: str = "marionette"
    workspace_id: str = "default"
    allow_runtime_deps: bool = False
    _owns_client: bool = field(default=False, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "workspace_id", _validate_workspace_id(self.workspace_id))
        object.__setattr__(self, "prefix", self.prefix.strip(":"))
        if self.client is None:
            object.__setattr__(
                self, "client", _redis_client(self.url or "redis://localhost:6379/0")
            )
            object.__setattr__(self, "_owns_client", True)

    @property
    def key_prefix(self) -> str:
        return f"{self.prefix}:workspaces:{self.workspace_id}"

    def artifact_store(self) -> RedisArtifactStore:
        return RedisArtifactStore(self.client, f"{self.key_prefix}:artifacts")

    def workflow_store(self) -> RedisWorkflowStore:
        return RedisWorkflowStore(self.client, f"{self.key_prefix}:workflows")

    def workflow_library(self, *, search: WorkflowSearch | None = None) -> WorkflowLibrary:
        return WorkflowLibrary(store=self.workflow_store(), search=search)

    def dependency_store(self) -> RedisDependencyStore:
        return RedisDependencyStore(self.client, f"{self.key_prefix}:deps")

    def dependency_manager(self) -> DependencyManager:
        return DependencyManager(
            store=self.dependency_store(), allow_runtime=self.allow_runtime_deps
        )

    def vector_store(self) -> RedisVectorStore:
        return RedisVectorStore(self.client, f"{self.key_prefix}:vectors")

    def approval_store(self) -> RedisApprovalStore:
        return RedisApprovalStore(self.client, f"{self.key_prefix}:approvals")

    def close(self) -> None:
        if self._owns_client and hasattr(self.client, "close"):
            self.client.close()


class RedisArtifactStore:
    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix

    def save(
        self,
        name: str,
        data: Any,
        *,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._validate_name(name)
        encoded, data_type = _encode_data(data)
        created_at = datetime.now(UTC).isoformat()
        tracked_metadata = {**(metadata or {}), "_data_type": data_type}
        encoded_payload = json.dumps(encoded)
        encoded_index = json.dumps(
            {"description": description, "created_at": created_at, "metadata": tracked_metadata}
        )
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(self._data_key, name, encoded_payload)
        pipe.hset(self._index_key, name, encoded_index)
        pipe.execute()
        return Artifact(
            name=name,
            path=name,
            description=description,
            created_at=created_at,
            metadata={
                key: value for key, value in tracked_metadata.items() if not key.startswith("_")
            },
        ).to_dict()

    def load(self, name: str) -> Any:
        self._validate_name(name)
        metadata = self._metadata(name)
        raw = self.client.hget(self._data_key, name)
        if metadata is None or raw is None:
            raise FileNotFoundError(f"Artifact not found: {name}")
        data_type = dict(metadata.get("metadata") or {}).get("_data_type", "text")
        return _decode_data(json.loads(_text(raw)), str(data_type))

    def exists(self, name: str) -> bool:
        self._validate_name(name)
        return bool(
            self.client.hexists(self._index_key, name) and self.client.hexists(self._data_key, name)
        )

    def get(self, name: str) -> dict[str, Any] | None:
        self._validate_name(name)
        metadata = self._metadata(name)
        if metadata is None or not self.client.hexists(self._data_key, name):
            return None
        return Artifact(
            name=name,
            path=name,
            description=str(metadata.get("description") or ""),
            created_at=str(metadata.get("created_at") or ""),
            metadata={
                key: value
                for key, value in dict(metadata.get("metadata") or {}).items()
                if not key.startswith("_")
            },
        ).to_dict()

    def list(self) -> builtins.list[dict[str, Any]]:
        return [
            artifact
            for name in sorted(map(_text, self.client.hkeys(self._index_key)))
            if (artifact := self.get(name)) is not None
        ]

    def delete(self, name: str) -> None:
        self._validate_name(name)
        self.client.hdel(self._index_key, name)
        self.client.hdel(self._data_key, name)

    @property
    def _index_key(self) -> str:
        return f"{self.prefix}:index"

    @property
    def _data_key(self) -> str:
        return f"{self.prefix}:data"

    def _metadata(self, name: str) -> dict[str, Any] | None:
        raw = self.client.hget(self._index_key, name)
        return None if raw is None else dict(json.loads(_text(raw)))

    def _validate_name(self, name: str) -> None:
        resolved = PurePosixPath("/") / name
        if ".." in resolved.parts:
            raise ValueError(f"Artifact path escapes storage root: {name!r}")


class RedisWorkflowStore:
    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix

    def save(self, workflow: Workflow) -> None:
        self._validate_name(workflow.name)
        with self.client.pipeline(transaction=True) as pipe:
            self._queue_save(pipe, workflow)
            pipe.execute()

    def modify(self, name: str, change: WorkflowChange) -> Workflow:
        self._validate_name(name)

        def publish(pipe: Any) -> Workflow:
            current = self._decode(
                name, pipe.hget(self._source_key, name), pipe.hget(self._metadata_key, name)
            )
            updated = change(current)
            pipe.multi()
            if updated is not current:
                self._queue_save(pipe, updated)
            return updated

        # redis-py reruns the entire callback on a WATCH conflict, including version selection.
        return self.client.transaction(
            publish, self._source_key, self._metadata_key, value_from_callable=True
        )

    def save_with_expected_version(self, workflow: Workflow, expected_version: int) -> None:
        self.modify(workflow.name, _checked_replacement(workflow, expected_version))

    def replace(self, workflow: Workflow) -> None:
        self.delete(workflow.name)
        self.save(workflow)

    def load(self, name: str, version: int | None = None) -> Workflow | None:
        self._validate_name(name)
        source_key = self._source_key if version is None else self._version_source_key
        metadata_key = self._metadata_key if version is None else self._version_metadata_key
        field = name if version is None else self._version_field(name, version)
        with self.client.pipeline(transaction=True) as pipe:
            pipe.hget(source_key, field)
            pipe.hget(metadata_key, field)
            source, metadata = pipe.execute()
        return self._decode(name, source, metadata)

    @staticmethod
    def _decode(
        name: str, source: bytes | str | None, raw_metadata: bytes | str | None
    ) -> Workflow | None:
        if source is None:
            return None
        metadata = json.loads(_text(raw_metadata or b"{}"))
        return Workflow.from_source(
            name=name,
            source=_text(source),
            description=str(metadata.get("description") or ""),
            tags=list(metadata.get("tags") or ()),
            version=int(metadata.get("version") or 1),
            created_at=str(metadata.get("created_at")) if metadata.get("created_at") else None,
            provenance=dict(
                metadata.get("provenance") or {"source": "redis", "created_by": "unknown"}
            ),
            validate_name=False,
        )

    def load_version(self, name: str, version: int) -> Workflow | None:
        return self.load(name, version=version)

    def delete(self, name: str) -> bool:
        self._validate_name(name)
        deleted = self.client.hdel(self._source_key, name)
        self.client.hdel(self._metadata_key, name)
        version_fields = [
            _text(field)
            for field in self.client.hkeys(self._version_source_key)
            if _text(field).startswith(f"{name}:")
        ]
        if version_fields:
            self.client.hdel(self._version_source_key, *version_fields)
            self.client.hdel(self._version_metadata_key, *version_fields)
        return bool(deleted)

    def list(self) -> builtins.list[Workflow]:
        workflows = [
            self.load(name) for name in sorted(map(_text, self.client.hkeys(self._source_key)))
        ]
        return [workflow for workflow in workflows if workflow is not None]

    def history(self, name: str) -> builtins.list[Workflow]:
        self._validate_name(name)
        workflows: list[Workflow] = []
        for field_name in sorted(
            map(_text, self.client.hkeys(self._version_source_key)),
            key=self._version_field_sort_key,
        ):
            workflow_name, version = self._parse_version_field(field_name)
            if workflow_name != name:
                continue
            loaded = self.load(name, version=version)
            if loaded is not None:
                workflows.append(loaded)
        current = self.load(name)
        if current is not None and all(item.version != current.version for item in workflows):
            workflows.append(current)
        return sorted(workflows, key=lambda item: item.version)

    @property
    def _source_key(self) -> str:
        return f"{self.prefix}:source"

    @property
    def _metadata_key(self) -> str:
        return f"{self.prefix}:metadata"

    @property
    def _version_source_key(self) -> str:
        return f"{self.prefix}:versions:source"

    @property
    def _version_metadata_key(self) -> str:
        return f"{self.prefix}:versions:metadata"

    def _queue_save(self, pipe: Any, workflow: Workflow) -> None:
        metadata = json.dumps(
            {
                "description": workflow.description,
                "created_at": workflow.created_at,
                "version": workflow.version,
                "tags": list(workflow.tags),
                "provenance": workflow.provenance or {},
            }
        )
        pipe.hset(self._source_key, workflow.name, workflow.source)
        pipe.hset(self._metadata_key, workflow.name, metadata)
        version_field = self._version_field(workflow.name, workflow.version)
        pipe.hset(self._version_source_key, version_field, workflow.source)
        pipe.hset(self._version_metadata_key, version_field, metadata)

    def _version_field(self, name: str, version: int) -> str:
        return f"{name}:{version}"

    def _parse_version_field(self, field: str) -> tuple[str, int]:
        name, _, version = field.rpartition(":")
        return name, int(version)

    def _version_field_sort_key(self, field: str) -> tuple[str, int]:
        return self._parse_version_field(field)

    def _validate_name(self, name: str) -> None:
        if not name.isidentifier():
            raise ValueError(f"Invalid workflow name: {name!r}")


class RedisDependencyStore:
    def __init__(self, client: Any, key: str) -> None:
        self.client = client
        self.key = key

    def list(self) -> builtins.list[str]:
        return sorted(map(_text, self.client.smembers(self.key)))

    def add(self, package: str) -> str:
        normalized = _normalize_package_spec(package)
        base_name = _package_base_name(normalized)
        for existing in self.list():
            if _package_base_name(existing) == base_name:
                self.client.srem(self.key, existing)
        self.client.sadd(self.key, normalized)
        return normalized

    def remove(self, package: str) -> bool:
        if not package or not package.strip():
            return False
        base_name = _package_base_name(package)
        removed = False
        for existing in self.list():
            if _package_base_name(existing) == base_name:
                removed = bool(self.client.srem(self.key, existing)) or removed
        return removed

    def clear(self) -> None:
        self.client.delete(self.key)

    def hash(self) -> str:
        return _hash_packages(self.list())

    def metadata(self) -> dict[str, Any]:
        return _dependency_metadata(self.list())


class RedisVectorStore:
    def __init__(self, client: Any, key: str) -> None:
        self.client = client
        self.key = key

    def get(
        self, *, workflow_name: str, part: str, fingerprint: str
    ) -> builtins.list[float] | None:
        raw = self.client.hget(self.key, _vector_key(workflow_name, part, fingerprint))
        if raw is None:
            return None
        return list(map(float, json.loads(_text(raw))["vector"]))

    def set(
        self, *, workflow_name: str, part: str, fingerprint: str, vector: Sequence[float]
    ) -> None:
        self.client.hset(
            self.key,
            _vector_key(workflow_name, part, fingerprint),
            json.dumps(
                {
                    "workflow_name": workflow_name,
                    "part": part,
                    "fingerprint": fingerprint,
                    "vector": list(map(float, vector)),
                }
            ),
        )

    def prune(self, valid_keys: builtins.set[tuple[str, str, str]]) -> None:
        valid = {_vector_key(*key) for key in valid_keys}
        for key in list(map(_text, self.client.hkeys(self.key))):
            if key not in valid:
                self.client.hdel(self.key, key)

    def list(self) -> builtins.list[dict[str, Any]]:
        return [
            dict(json.loads(_text(value)))
            for _, value in sorted(self.client.hgetall(self.key).items())
        ]


def _redis_client(url: str) -> Any:
    try:
        import redis
    except ImportError as exc:
        raise ImportError(
            "RedisStorage requires the redis extra: pip install 'marionette[redis]'"
        ) from exc
    return redis.Redis.from_url(url)


def _redis_watch_errors() -> tuple[type[BaseException], ...]:
    try:
        from redis.exceptions import WatchError
    except ImportError:
        return ()
    return (WatchError,)


def _encode_data(data: Any) -> tuple[Any, str]:
    if isinstance(data, bytes):
        return {"base64": base64.b64encode(data).decode()}, "bytes"
    if isinstance(data, dict | list):
        return data, "json"
    return str(data), "text"


def _decode_data(data: Any, data_type: str) -> Any:
    if data_type == "bytes":
        return base64.b64decode(str(data["base64"]))
    return data


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode()
    return str(value)


def _vector_key(workflow_name: str, part: str, fingerprint: str) -> str:
    return f"{workflow_name}:{part}:{fingerprint}"


class RedisApprovalStore:
    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix

    @property
    def _records_key(self) -> str:
        return f"{self.prefix}:records"

    def save(self, request: ApprovalRequest) -> None:
        self.client.hset(
            self._records_key,
            request.id,
            json.dumps(encode_wire(request.to_dict()), sort_keys=True),
        )

    def get(self, approval_id: str) -> ApprovalRequest | None:
        raw = self.client.hget(self._records_key, approval_id)
        if raw is None:
            return None
        return ApprovalRequest.from_dict(decode_wire(json.loads(_text(raw))))

    def list(self, *, status: ApprovalStatus | None = None) -> builtins.list[ApprovalRequest]:
        raw_map = self.client.hgetall(self._records_key) or {}
        items = [
            ApprovalRequest.from_dict(decode_wire(json.loads(_text(value))))
            for value in raw_map.values()
        ]
        if status is not None:
            items = [item for item in items if item.status == status]
        return sorted(items, key=lambda item: item.created_at)

    def decide(
        self,
        approval_id: str,
        *,
        status: Literal["approved", "denied"],
        approver: str,
        note: str | None = None,
    ) -> ApprovalRequest:
        now = datetime.now(UTC)
        watch_errors = _redis_watch_errors()
        for _ in range(16):
            pipe = self.client.pipeline()
            try:
                pipe.watch(self._records_key)
                raw = pipe.hget(self._records_key, approval_id)
                if raw is None:
                    pipe.unwatch()
                    raise LookupError(f"Approval request not found: {approval_id}")
                existing = ApprovalRequest.from_dict(decode_wire(json.loads(_text(raw))))
                if status == "approved" and _is_expired(existing, now):
                    expired = replace(existing, status="expired")
                    pipe.multi()
                    pipe.hset(
                        self._records_key,
                        approval_id,
                        json.dumps(encode_wire(expired.to_dict()), sort_keys=True),
                    )
                    pipe.execute()
                    raise ValueError(f"Approval request {approval_id} has expired")
                if existing.status != "pending":
                    pipe.unwatch()
                    raise ValueError(
                        f"Approval request {approval_id} cannot be {status} "
                        f"from status {existing.status!r}"
                    )
                decided = replace(
                    existing,
                    status=status,
                    approver=approver,
                    decision_note=note,
                    decided_at=now.isoformat(),
                )
                pipe.multi()
                pipe.hset(
                    self._records_key,
                    approval_id,
                    json.dumps(encode_wire(decided.to_dict()), sort_keys=True),
                )
                pipe.execute()
                return decided
            except watch_errors:
                continue
            finally:
                pipe.reset()
        raise RuntimeError("Failed to decide approval due to concurrent Redis modifications")

    def consume_matching(
        self,
        *,
        action: str,
        arguments_hash: str,
        rule_id: str | None = None,
        context: dict[str, Any] | Any = None,
        match_context_keys: Any = (),
    ) -> ApprovalRequest | None:
        now = datetime.now(UTC)
        candidate_context = dict(context or {})
        watch_errors = _redis_watch_errors()
        for _ in range(16):
            pipe = self.client.pipeline()
            try:
                pipe.watch(self._records_key)
                raw_map = pipe.hgetall(self._records_key) or {}
                items = [
                    ApprovalRequest.from_dict(decode_wire(json.loads(_text(value))))
                    for value in raw_map.values()
                ]
                selected: ApprovalRequest | None = None
                expired_updates: list[ApprovalRequest] = []
                for item in sorted(items, key=lambda entry: entry.created_at):
                    if item.status != "approved":
                        continue
                    if item.action != action or item.arguments_hash != arguments_hash:
                        continue
                    if rule_id is not None and item.rule_id != rule_id:
                        continue
                    if _is_expired(item, now):
                        expired_updates.append(replace(item, status="expired"))
                        continue
                    if not _context_matches(item.context, candidate_context, match_context_keys):
                        continue
                    selected = item
                    break
                if selected is None and not expired_updates:
                    pipe.unwatch()
                    return None
                pipe.multi()
                for expired in expired_updates:
                    pipe.hset(
                        self._records_key,
                        expired.id,
                        json.dumps(encode_wire(expired.to_dict()), sort_keys=True),
                    )
                consumed: ApprovalRequest | None = None
                if selected is not None:
                    consumed = replace(selected, status="consumed", consumed_at=now.isoformat())
                    pipe.hset(
                        self._records_key,
                        consumed.id,
                        json.dumps(encode_wire(consumed.to_dict()), sort_keys=True),
                    )
                pipe.execute()
                return consumed
            except watch_errors:
                continue
            finally:
                pipe.reset()
        raise RuntimeError("Failed to consume approval due to concurrent Redis modifications")
