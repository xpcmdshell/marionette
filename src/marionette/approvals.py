from __future__ import annotations

import builtins
import hashlib
import json
import os
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Any, Literal, Protocol, runtime_checkable
from uuid import uuid4

from marionette._locks import file_lock
from marionette.guest import decode_wire, encode_wire
from marionette.wire import encode_message

ApprovalStatus = Literal["pending", "approved", "denied", "consumed", "expired"]


def _sort_keys(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {
            str(k): _sort_keys(v) for k, v in sorted(value.items(), key=lambda item: str(item[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_sort_keys(item) for item in value]
    return value


def canonical_arguments_hash(action: str, arguments: Mapping[str, Any]) -> str:
    """Return a deterministic, type-preserving SHA-256 digest of action and arguments.

    Uses MessagePack encoding so binary values and dicts resembling wire-tagged
    bytes always produce distinct digests.
    """
    packet = encode_message(
        {
            "type": "approval.hash",
            "id": "0",
            "action": str(action),
            "arguments": _sort_keys(dict(arguments)),
        }
    )
    return hashlib.sha256(packet).hexdigest()


@dataclass(frozen=True, slots=True)
class ApprovalRequest:
    id: str
    action: str
    arguments: dict[str, Any]
    arguments_hash: str
    rule_id: str
    reason: str
    status: ApprovalStatus
    created_at: str
    caller: str
    session_id: str
    execution_id: str | None = None
    context: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)
    approver: str | None = None
    decision_note: str | None = None
    decided_at: str | None = None
    expires_at: str | None = None
    consumed_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ApprovalRequest:
        return cls(
            id=str(data["id"]),
            action=str(data["action"]),
            arguments=dict(data.get("arguments") or {}),
            arguments_hash=str(data["arguments_hash"]),
            rule_id=str(data["rule_id"]),
            reason=str(data["reason"]),
            status=data["status"],
            created_at=str(data["created_at"]),
            caller=str(data["caller"]),
            session_id=str(data["session_id"]),
            execution_id=None if data.get("execution_id") is None else str(data["execution_id"]),
            context=dict(data.get("context") or {}),
            metadata=dict(data.get("metadata") or {}),
            approver=None if data.get("approver") is None else str(data["approver"]),
            decision_note=None if data.get("decision_note") is None else str(data["decision_note"]),
            decided_at=None if data.get("decided_at") is None else str(data["decided_at"]),
            expires_at=None if data.get("expires_at") is None else str(data["expires_at"]),
            consumed_at=None if data.get("consumed_at") is None else str(data["consumed_at"]),
        )


def _is_expired(request: ApprovalRequest, now: datetime) -> bool:
    if request.expires_at is None:
        return False
    return datetime.fromisoformat(request.expires_at) <= now


def _context_matches(
    stored: Mapping[str, Any],
    candidate: Mapping[str, Any],
    match_keys: Sequence[str],
) -> bool:
    for key in match_keys:
        if key not in stored or key not in candidate:
            return False
        left, right = stored[key], candidate[key]
        if left is None or right is None:
            return False
        if type(left) is not type(right) or left != right:
            return False
    return True


class ApprovalRequiredError(PermissionError):
    """Raised when policy requires a durable human approval before proceeding."""

    kind = "approval_required"

    def __init__(self, *, approval: ApprovalRequest, decision: Any) -> None:
        self.approval = approval
        self.decision = decision
        super().__init__(
            f"Approval required for {approval.action} (approval_id={approval.id}): "
            f"{approval.rule_id}: {approval.reason}"
        )

    @property
    def evidence(self) -> dict[str, Any]:
        return {
            "approval": self.approval.to_dict(),
            "decision": self.decision.to_dict() if hasattr(self.decision, "to_dict") else None,
        }


@runtime_checkable
class ApprovalStore(Protocol):
    def save(self, request: ApprovalRequest) -> None: ...

    def get(self, approval_id: str) -> ApprovalRequest | None: ...

    def list(self, *, status: ApprovalStatus | None = None) -> builtins.list[ApprovalRequest]: ...

    def decide(
        self,
        approval_id: str,
        *,
        status: Literal["approved", "denied"],
        approver: str,
        note: str | None = None,
    ) -> ApprovalRequest: ...

    def consume_matching(
        self,
        *,
        action: str,
        arguments_hash: str,
        rule_id: str | None = None,
        context: Mapping[str, Any] | None = None,
        match_context_keys: Sequence[str] = (),
    ) -> ApprovalRequest | None: ...


class MemoryApprovalStore:
    def __init__(self) -> None:
        self._records: dict[str, ApprovalRequest] = {}
        self._lock = Lock()

    def save(self, request: ApprovalRequest) -> None:
        with self._lock:
            self._records[request.id] = request

    def get(self, approval_id: str) -> ApprovalRequest | None:
        with self._lock:
            return self._records.get(approval_id)

    def list(self, *, status: ApprovalStatus | None = None) -> builtins.list[ApprovalRequest]:
        with self._lock:
            items = list(self._records.values())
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
        with self._lock:
            existing = self._records.get(approval_id)
            if existing is None:
                raise LookupError(f"Approval request not found: {approval_id}")
            if status == "approved" and _is_expired(existing, now):
                self._records[approval_id] = replace(existing, status="expired")
                raise ValueError(f"Approval request {approval_id} has expired")
            if existing.status != "pending":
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
            self._records[approval_id] = decided
            return decided

    def consume_matching(
        self,
        *,
        action: str,
        arguments_hash: str,
        rule_id: str | None = None,
        context: Mapping[str, Any] | None = None,
        match_context_keys: Sequence[str] = (),
    ) -> ApprovalRequest | None:
        now = datetime.now(UTC)
        candidate_context = dict(context or {})
        with self._lock:
            for item in sorted(self._records.values(), key=lambda entry: entry.created_at):
                if item.status != "approved":
                    continue
                if item.action != action or item.arguments_hash != arguments_hash:
                    continue
                if rule_id is not None and item.rule_id != rule_id:
                    continue
                if _is_expired(item, now):
                    self._records[item.id] = replace(item, status="expired")
                    continue
                if not _context_matches(item.context, candidate_context, match_context_keys):
                    continue
                consumed = replace(item, status="consumed", consumed_at=now.isoformat())
                self._records[item.id] = consumed
                return consumed
        return None


class FileApprovalStore:
    def __init__(self, directory: Path | str) -> None:
        self.directory = Path(directory).resolve()
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if os.name == "posix":
            os.chmod(self.directory, 0o700)
        self._lock_path = self.directory / ".approvals.lock"

    def _path(self, approval_id: str) -> Path:
        if not approval_id or "/" in approval_id or "\\" in approval_id or ".." in approval_id:
            raise ValueError(f"Invalid approval_id: {approval_id!r}")
        return self.directory / f"{approval_id}.json"

    def _write_atomic(self, request: ApprovalRequest) -> None:
        target = self._path(request.id)
        payload = json.dumps(encode_wire(request.to_dict()), sort_keys=True, indent=2)
        fd, temp_name = tempfile.mkstemp(dir=self.directory, prefix=".apr-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
            os.replace(temp_name, target)
        except BaseException:
            if os.path.exists(temp_name):
                os.unlink(temp_name)
            raise

    def _read_path(self, path: Path) -> ApprovalRequest | None:
        if not path.exists():
            return None
        raw = decode_wire(json.loads(path.read_text(encoding="utf-8")))
        return ApprovalRequest.from_dict(raw)

    def save(self, request: ApprovalRequest) -> None:
        with file_lock(self._lock_path):
            self._write_atomic(request)

    def get(self, approval_id: str) -> ApprovalRequest | None:
        with file_lock(self._lock_path):
            return self._read_path(self._path(approval_id))

    def list(self, *, status: ApprovalStatus | None = None) -> builtins.list[ApprovalRequest]:
        with file_lock(self._lock_path):
            items = []
            for path in sorted(self.directory.glob("*.json")):
                loaded = self._read_path(path)
                if loaded is not None:
                    items.append(loaded)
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
        with file_lock(self._lock_path):
            existing = self._read_path(self._path(approval_id))
            if existing is None:
                raise LookupError(f"Approval request not found: {approval_id}")
            if status == "approved" and _is_expired(existing, now):
                self._write_atomic(replace(existing, status="expired"))
                raise ValueError(f"Approval request {approval_id} has expired")
            if existing.status != "pending":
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
            self._write_atomic(decided)
            return decided

    def consume_matching(
        self,
        *,
        action: str,
        arguments_hash: str,
        rule_id: str | None = None,
        context: Mapping[str, Any] | None = None,
        match_context_keys: Sequence[str] = (),
    ) -> ApprovalRequest | None:
        now = datetime.now(UTC)
        candidate_context = dict(context or {})
        with file_lock(self._lock_path):
            items = []
            for path in sorted(self.directory.glob("*.json")):
                loaded = self._read_path(path)
                if loaded is not None:
                    items.append(loaded)
            for item in sorted(items, key=lambda entry: entry.created_at):
                if item.status != "approved":
                    continue
                if item.action != action or item.arguments_hash != arguments_hash:
                    continue
                if rule_id is not None and item.rule_id != rule_id:
                    continue
                if _is_expired(item, now):
                    self._write_atomic(replace(item, status="expired"))
                    continue
                if not _context_matches(item.context, candidate_context, match_context_keys):
                    continue
                consumed = replace(item, status="consumed", consumed_at=now.isoformat())
                self._write_atomic(consumed)
                return consumed
        return None


class ApprovalManager:
    """Durable approval lifecycle facade for creating, deciding, and consuming grants."""

    def __init__(self, store: ApprovalStore | None = None) -> None:
        self.store: ApprovalStore = store if store is not None else MemoryApprovalStore()

    def create(
        self,
        *,
        action: str,
        arguments: Mapping[str, Any],
        rule_id: str,
        reason: str,
        caller: str,
        session_id: str,
        execution_id: str | None = None,
        context: Mapping[str, Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        expires_in: float | None = None,
        arguments_hash: str | None = None,
    ) -> ApprovalRequest:
        now = datetime.now(UTC)
        expires_at = None
        if expires_in is not None:
            if isinstance(expires_in, bool) or expires_in <= 0:
                raise ValueError("expires_in must be positive")
            expires_at = (now + timedelta(seconds=float(expires_in))).isoformat()
        args_copy = dict(arguments)
        request = ApprovalRequest(
            id=f"apr_{uuid4().hex}",
            action=str(action),
            arguments=args_copy,
            arguments_hash=(
                arguments_hash
                if arguments_hash is not None
                else canonical_arguments_hash(action, args_copy)
            ),
            rule_id=str(rule_id),
            reason=str(reason),
            status="pending",
            created_at=now.isoformat(),
            caller=str(caller),
            session_id=str(session_id),
            execution_id=execution_id,
            context=dict(context or {}),
            metadata=dict(metadata or {}),
            expires_at=expires_at,
        )
        self.store.save(request)
        return request

    def get(self, approval_id: str) -> ApprovalRequest | None:
        return self.store.get(approval_id)

    def list(self, *, status: ApprovalStatus | None = None) -> builtins.list[ApprovalRequest]:
        return self.store.list(status=status)

    def approve(
        self, approval_id: str, *, approver: str, note: str | None = None
    ) -> ApprovalRequest:
        if not approver or not approver.strip():
            raise ValueError("approver must be a non-empty string")
        return self.store.decide(approval_id, status="approved", approver=approver, note=note)

    def deny(
        self, approval_id: str, *, approver: str, reason: str | None = None
    ) -> ApprovalRequest:
        if not approver or not approver.strip():
            raise ValueError("approver must be a non-empty string")
        return self.store.decide(approval_id, status="denied", approver=approver, note=reason)

    def consume_matching(
        self,
        *,
        action: str,
        arguments: Mapping[str, Any],
        rule_id: str | None = None,
        context: Mapping[str, Any] | None = None,
        match_context_keys: Sequence[str] = (),
    ) -> ApprovalRequest | None:
        digest = canonical_arguments_hash(action, arguments)
        return self.store.consume_matching(
            action=str(action),
            arguments_hash=digest,
            rule_id=rule_id,
            context=dict(context or {}),
            match_context_keys=tuple(match_context_keys),
        )
