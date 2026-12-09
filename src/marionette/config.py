from __future__ import annotations

import fnmatch
import os
import re
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Self

from marionette.agent_tool import TOOL_TIMEOUT_SECONDS, AgentSession, OutputBudget
from marionette.boundary import BoundaryContext, BoundaryMiddleware, BoundaryRequest
from marionette.dependencies import DependencyManager, MemoryDependencyStore
from marionette.executors import (
    Executor,
    LocalPython,
    MicrosandboxPython,
    ModalPython,
    Pyodide,
    RemotePython,
    SpritePython,
)
from marionette.production import (
    AuditLog,
    JsonlAuditSink,
    LoggingAuditSink,
    PolicyDecision,
    call_budget_middleware,
    opentelemetry_middleware,
    policy_middleware,
)
from marionette.redis_storage import RedisStorage
from marionette.runtime import Runtime
from marionette.sandbox import Sandbox
from marionette.session import Session
from marionette.storage import FileStorage, Storage, _validate_workspace_id
from marionette.tool_config import ToolConfig

_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_KNOWN_SECTIONS = frozenset(
    {"workspace", "executor", "sandbox", "tools", "deps", "policy", "output_budget"}
)
_SUPPORTED_EXECUTORS = frozenset({"local", "pyodide", "microsandbox", "modal", "sprite", "remote"})
_SANDBOX_EXECUTORS = frozenset({"pyodide", "microsandbox", "modal", "sprite"})

_SECTION_KEYS: dict[str, frozenset[str]] = {
    "workspace": frozenset(
        {
            "storage",
            "path",
            "layout",
            "redis_url",
            "redis_prefix",
            "workspace_id",
            "allow_runtime_deps",
        }
    ),
    "executor": frozenset(
        {
            "type",
            "workdir",
            "python",
            "venv_path",
            "startup_timeout",
            "deno_executable",
            "deno_dir",
            "image",
            "cpus",
            "memory_mb",
            "network",
            "workspace",
            "env",
            "app_name",
            "sandbox_timeout",
            "token",
            "url",
            "auth_token",
        }
    ),
    "sandbox": frozenset({"fs", "network", "commands", "read_paths", "write_paths"}),
    "tools": frozenset({"directories", "factory"}),
    "deps": frozenset({"sync_on_start", "packages"}),
    "policy": frozenset(
        {
            "default_effect",
            "rules",
            "max_tool_calls_per_run",
            "per_namespace",
            "audit_jsonl",
            "audit_logging",
            "opentelemetry",
        }
    ),
    "output_budget": frozenset(
        {
            "max_value_bytes",
            "max_stdout_bytes",
            "max_stderr_bytes",
            "artifact_prefix",
            "preview_chars",
        }
    ),
}
_POLICY_RULE_KEYS = frozenset({"action", "effect", "rule_id", "reason"})


def _expand_env(value: Any, *, source: Path) -> Any:
    if isinstance(value, str):

        def replace_match(match: re.Match[str]) -> str:
            var_name = match.group(1)
            resolved = os.environ.get(var_name)
            if resolved is None:
                raise ValueError(
                    f"Environment variable {var_name!r} referenced in {source} is not set"
                )
            return resolved

        return _ENV_VAR_RE.sub(replace_match, value)
    if isinstance(value, list):
        return [_expand_env(item, source=source) for item in value]
    if isinstance(value, dict):
        return {key: _expand_env(item, source=source) for key, item in value.items()}
    return value


def _resolve_path(raw: str | Path, *, base_dir: Path, follow_symlinks: bool = True) -> Path:
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = base_dir / path
    return path.resolve() if follow_symlinks else path.absolute()


def _require_list_of_strings(value: Any, *, field_name: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise ValueError(f"{field_name} must be a list of strings")
    result: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        result.append(item)
    return tuple(result)


def _parse_bool(value: Any, *, field_name: str, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized == "true":
            return True
        if normalized == "false":
            return False
    raise ValueError(f"{field_name} must be a boolean (or 'true'/'false'), got {value!r}")


def _check_section_keys(section_name: str, data: Mapping[str, Any], *, source: Path) -> None:
    allowed = _SECTION_KEYS[section_name]
    unknown = sorted(set(data) - allowed)
    if unknown:
        raise ValueError(f"{source}: unknown key(s) in [{section_name}]: {', '.join(unknown)}")


@dataclass(frozen=True, slots=True)
class PolicyRule:
    action: str
    effect: Literal["allow", "deny"]
    rule_id: str = ""
    reason: str = ""

    def __post_init__(self) -> None:
        if not self.action or not isinstance(self.action, str):
            raise ValueError("Policy rule action must be a non-empty string")
        if self.effect not in ("allow", "deny"):
            raise ValueError(f"Policy rule effect must be 'allow' or 'deny', got {self.effect!r}")


def _parse_policy_rules(raw_rules: Any) -> tuple[PolicyRule, ...]:
    if raw_rules is None:
        return ()
    if isinstance(raw_rules, (str, bytes)) or not isinstance(raw_rules, Sequence):
        raise ValueError("[policy].rules must be a list of rule tables")
    parsed: list[PolicyRule] = []
    for index, item in enumerate(raw_rules):
        if not isinstance(item, Mapping):
            raise ValueError(f"[policy].rules[{index}] must be a table")
        unknown = sorted(set(item) - _POLICY_RULE_KEYS)
        if unknown:
            raise ValueError(f"Unknown key(s) in [policy].rules[{index}]: {', '.join(unknown)}")
        if "action" not in item or "effect" not in item:
            raise ValueError(f"[policy].rules[{index}] requires both 'action' and 'effect'")
        parsed.append(
            PolicyRule(
                action=str(item["action"]),
                effect=item["effect"],
                rule_id=str(item.get("rule_id", "")),
                reason=str(item.get("reason", "")),
            )
        )
    return tuple(parsed)


def _declarative_policy_middleware(
    rules: Sequence[PolicyRule],
    *,
    default_effect: Literal["allow", "deny"] = "allow",
    audit_log: AuditLog | None = None,
) -> BoundaryMiddleware:
    compiled = tuple(rules)

    def evaluate(request: BoundaryRequest, _context: BoundaryContext) -> PolicyDecision:
        candidates = [request.name]
        if request.target == "tools" and request.method == "call":
            tool_name = str(request.arguments.get("name") or "")
            if tool_name:
                candidates.insert(0, f"tools.{tool_name}")
        for index, rule in enumerate(compiled):
            if any(fnmatch.fnmatchcase(candidate, rule.action) for candidate in candidates):
                rule_id = rule.rule_id or f"manifest-rule-{index + 1}"
                reason = rule.reason or f"Matched manifest rule {rule.action!r}"
                if rule.effect == "deny":
                    return PolicyDecision.deny(rule_id=rule_id, reason=reason)
                return PolicyDecision.allow(rule_id=rule_id, reason=reason)
        if default_effect == "deny":
            return PolicyDecision.deny(
                rule_id="manifest-default-deny",
                reason=f"Action {candidates[0]!r} denied by manifest default policy",
            )
        return PolicyDecision.allow(
            rule_id="manifest-default-allow",
            reason=f"Action {candidates[0]!r} allowed by manifest default policy",
        )

    return policy_middleware(evaluate, audit_log=audit_log)


@dataclass(frozen=True, slots=True)
class WorkspaceConfig:
    """Declarative workspace manifest loaded from ``marionette.toml``."""

    source_path: Path
    base_dir: Path
    workspace: dict[str, Any] = field(default_factory=dict)
    executor: dict[str, Any] = field(default_factory=dict)
    sandbox: dict[str, Any] = field(default_factory=dict)
    tools: dict[str, Any] = field(default_factory=dict)
    deps: dict[str, Any] = field(default_factory=dict)
    policy: dict[str, Any] = field(default_factory=dict)
    output_budget_config: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_file(cls, path: str | Path) -> WorkspaceConfig:
        source = Path(path).expanduser().resolve()
        if not source.is_file():
            raise FileNotFoundError(f"Marionette config file not found: {source}")
        raw = tomllib.loads(source.read_text(encoding="utf-8"))
        unknown = sorted(set(raw) - _KNOWN_SECTIONS)
        if unknown:
            raise ValueError(f"Unknown section(s) in {source}: {', '.join(unknown)}")
        expanded = _expand_env(raw, source=source)

        for section_name in _KNOWN_SECTIONS:
            section = expanded.get(section_name)
            if section is None:
                continue
            if not isinstance(section, Mapping):
                raise ValueError(f"{source}: [{section_name}] must be a TOML table")
            _check_section_keys(section_name, section, source=source)

        executor_section = dict(expanded.get("executor") or {})
        executor_type = executor_section.get("type")
        if not isinstance(executor_type, str) or executor_type not in _SUPPORTED_EXECUTORS:
            raise ValueError(
                f"{source}: [executor] must declare type as one of "
                f"{', '.join(sorted(_SUPPORTED_EXECUTORS))}"
            )
        config = cls(
            source_path=source,
            base_dir=source.parent,
            workspace=dict(expanded.get("workspace") or {}),
            executor=executor_section,
            sandbox=dict(expanded.get("sandbox") or {}),
            tools=dict(expanded.get("tools") or {}),
            deps=dict(expanded.get("deps") or {}),
            policy=dict(expanded.get("policy") or {}),
            output_budget_config=dict(expanded.get("output_budget") or {}),
        )
        config._validate()
        return config

    def _validate(self) -> None:
        # Validate every section upfront without disk writes or network side effects.
        if self.sandbox and self.executor_type not in _SANDBOX_EXECUTORS:
            raise ValueError(
                f"[sandbox] is only supported for {', '.join(sorted(_SANDBOX_EXECUTORS))} "
                f"executors, not {self.executor_type!r}"
            )
        _ = self.output_budget
        _ = self.build_sandbox()
        tools = self.build_tool_config()
        if self.executor_type == "remote" and tools is not None:
            raise ValueError(
                "[tools] cannot be configured when [executor] type='remote'; "
                "configure tools on the satellite Runtime"
            )
        self._validate_workspace()
        self._validate_deps()
        self._validate_policy()
        _ = self.build_executor()

    def _validate_workspace(self) -> None:
        if not self.workspace:
            return
        _parse_bool(
            self.workspace.get("allow_runtime_deps"),
            field_name="[workspace].allow_runtime_deps",
            default=False,
        )
        storage_kind = self.workspace.get("storage")
        if storage_kind is None:
            storage_kind = "file" if self.workspace.get("path") is not None else "memory"
        if storage_kind not in ("file", "redis", "memory"):
            raise ValueError(
                f"[workspace] storage must be 'file', 'redis', or 'memory', got {storage_kind!r}"
            )
        workspace_id = _validate_workspace_id(str(self.workspace.get("workspace_id", "default")))
        if storage_kind == "redis" and not self.workspace.get("redis_url"):
            raise ValueError("[workspace] storage='redis' requires 'redis_url'")
        if storage_kind == "file":
            if self.workspace.get("path") is None:
                raise ValueError("[workspace] storage='file' requires 'path'")
            layout = self.workspace.get(
                "layout", "flat" if workspace_id == "default" else "workspace"
            )
            if layout not in ("workspace", "flat"):
                raise ValueError("[workspace] layout must be 'workspace' or 'flat'")
            if layout == "flat" and workspace_id != "default":
                raise ValueError("[workspace] layout='flat' only supports workspace_id='default'")

    def _validate_deps(self) -> None:
        _parse_bool(
            self.deps.get("sync_on_start"),
            field_name="[deps].sync_on_start",
            default=True,
        )
        if "packages" in self.deps:
            _require_list_of_strings(self.deps.get("packages"), field_name="[deps].packages")

    def _validate_policy(self) -> None:
        if not self.policy:
            return
        _parse_bool(
            self.policy.get("audit_logging"),
            field_name="[policy].audit_logging",
            default=False,
        )
        _parse_bool(
            self.policy.get("opentelemetry"),
            field_name="[policy].opentelemetry",
            default=False,
        )
        default_effect = self.policy.get("default_effect", "allow")
        if default_effect not in ("allow", "deny"):
            raise ValueError(
                f"[policy] default_effect must be 'allow' or 'deny', got {default_effect!r}"
            )
        _parse_policy_rules(self.policy.get("rules"))
        max_calls = self.policy.get("max_tool_calls_per_run")
        per_namespace = self.policy.get("per_namespace")
        if max_calls is not None or per_namespace is not None:
            call_budget_middleware(max_calls_per_run=max_calls, per_namespace=per_namespace)

    @property
    def executor_type(self) -> str:
        return str(self.executor["type"])

    @property
    def sync_deps(self) -> bool:
        return _parse_bool(
            self.deps.get("sync_on_start"),
            field_name="[deps].sync_on_start",
            default=True,
        )

    @property
    def output_budget(self) -> OutputBudget | None:
        if not self.output_budget_config:
            return None
        return OutputBudget(
            max_value_bytes=self.output_budget_config.get("max_value_bytes"),
            max_stdout_bytes=self.output_budget_config.get("max_stdout_bytes"),
            max_stderr_bytes=self.output_budget_config.get("max_stderr_bytes"),
            artifact_prefix=str(self.output_budget_config.get("artifact_prefix", "_outputs")),
            preview_chars=int(self.output_budget_config.get("preview_chars", 1000)),
        )

    def build_sandbox(self) -> Sandbox:
        if not self.sandbox:
            return Sandbox.locked()
        raw_read = _require_list_of_strings(
            self.sandbox.get("read_paths"), field_name="[sandbox].read_paths"
        )
        raw_write = _require_list_of_strings(
            self.sandbox.get("write_paths"), field_name="[sandbox].write_paths"
        )
        # Resolve relative paths against the manifest directory only for local Pyodide;
        # VM/container executors interpret paths inside their guest filesystem.
        if self.executor_type == "pyodide":
            read_paths = tuple(
                str(_resolve_path(item, base_dir=self.base_dir)) for item in raw_read
            )
            write_paths = tuple(
                str(_resolve_path(item, base_dir=self.base_dir)) for item in raw_write
            )
        else:
            read_paths = raw_read
            write_paths = raw_write
        return Sandbox(
            fs=self.sandbox.get("fs", "vfs"),
            network=str(self.sandbox.get("network", "deny")),
            commands=str(self.sandbox.get("commands", "deny")),
            read_paths=read_paths,
            write_paths=write_paths,
        )

    def build_tool_config(self) -> ToolConfig | None:
        raw_directories = self.tools.get("directories")
        factory = self.tools.get("factory")
        if raw_directories is not None and factory is not None:
            raise ValueError("[tools] cannot specify both 'directories' and 'factory'")
        if factory is not None:
            return ToolConfig.factory(str(factory))
        directories = _require_list_of_strings(raw_directories, field_name="[tools].directories")
        if directories:
            resolved = [_resolve_path(item, base_dir=self.base_dir) for item in directories]
            return ToolConfig.directory(resolved[0], *resolved[1:])
        return None

    def build_storage(self) -> Storage | None:
        if not self.workspace:
            return None
        storage_kind = self.workspace.get("storage")
        if storage_kind is None:
            storage_kind = "file" if self.workspace.get("path") is not None else "memory"
        allow_runtime_deps = _parse_bool(
            self.workspace.get("allow_runtime_deps"),
            field_name="[workspace].allow_runtime_deps",
            default=False,
        )
        workspace_id = str(self.workspace.get("workspace_id", "default"))
        if storage_kind == "memory":
            return None
        if storage_kind == "redis":
            redis_url = self.workspace.get("redis_url")
            if not redis_url:
                raise ValueError("[workspace] storage='redis' requires 'redis_url'")
            return RedisStorage(
                url=str(redis_url),
                prefix=str(self.workspace.get("redis_prefix", "marionette")),
                workspace_id=workspace_id,
                allow_runtime_deps=allow_runtime_deps,
            )
        if storage_kind == "file":
            raw_path = self.workspace.get("path")
            if raw_path is None:
                raise ValueError("[workspace] storage='file' requires 'path'")
            layout = self.workspace.get(
                "layout", "flat" if workspace_id == "default" else "workspace"
            )
            return FileStorage(
                _resolve_path(raw_path, base_dir=self.base_dir),
                workspace_id=workspace_id,
                allow_runtime_deps=allow_runtime_deps,
                layout=layout,
            )
        raise ValueError(
            f"[workspace] storage must be 'file', 'redis', or 'memory', got {storage_kind!r}"
        )

    def build_middleware(self) -> tuple[BoundaryMiddleware, ...]:
        if not self.policy:
            return ()
        sinks: list[Any] = []
        audit_jsonl = self.policy.get("audit_jsonl")
        if audit_jsonl:
            sinks.append(JsonlAuditSink(_resolve_path(audit_jsonl, base_dir=self.base_dir)))
        if _parse_bool(
            self.policy.get("audit_logging"),
            field_name="[policy].audit_logging",
            default=False,
        ):
            sinks.append(LoggingAuditSink())

        audit_log: AuditLog | None = None
        if len(sinks) == 1:
            audit_log = AuditLog(sink=sinks[0], retain_entries=False)
        elif len(sinks) > 1:

            def fanout(entry: dict[str, Any]) -> None:
                for sink in sinks:
                    sink.write(entry)

            audit_log = AuditLog(sink=fanout, retain_entries=False)

        middlewares: list[BoundaryMiddleware] = []
        if _parse_bool(
            self.policy.get("opentelemetry"),
            field_name="[policy].opentelemetry",
            default=False,
        ):
            middlewares.append(opentelemetry_middleware())

        parsed_rules = _parse_policy_rules(self.policy.get("rules"))
        default_effect = self.policy.get("default_effect", "allow")
        if parsed_rules or default_effect == "deny" or audit_log is not None:
            middlewares.append(
                _declarative_policy_middleware(
                    parsed_rules, default_effect=default_effect, audit_log=audit_log
                )
            )

        max_calls = self.policy.get("max_tool_calls_per_run")
        per_namespace = self.policy.get("per_namespace")
        if max_calls is not None or per_namespace is not None:
            middlewares.append(
                call_budget_middleware(
                    max_calls_per_run=max_calls,
                    per_namespace=per_namespace,
                    audit_log=audit_log,
                )
            )
        return tuple(middlewares)

    def build_runtime(self) -> Runtime:
        storage = self.build_storage()
        try:
            tools = self.build_tool_config()
            middleware = self.build_middleware()
            packages = _require_list_of_strings(
                self.deps.get("packages"), field_name="[deps].packages"
            )
            allow_runtime_deps = _parse_bool(
                self.workspace.get("allow_runtime_deps"),
                field_name="[workspace].allow_runtime_deps",
                default=False,
            )
            deps: DependencyManager | Sequence[str] | None = None
            if packages:
                if storage is not None:
                    manager = storage.dependency_manager()
                    for package in packages:
                        if package not in manager.list():
                            manager.store.add(package)
                    deps = manager
                else:
                    deps = DependencyManager(
                        store=MemoryDependencyStore(packages),
                        allow_runtime=allow_runtime_deps,
                    )
            elif storage is None and allow_runtime_deps:
                deps = DependencyManager(
                    store=MemoryDependencyStore(),
                    allow_runtime=True,
                )
            return Runtime(
                tools=tools,
                storage=storage,
                deps=deps,
                middleware=middleware,
            )
        except BaseException:
            close_storage = getattr(storage, "close", None)
            if callable(close_storage):
                close_storage()
            raise

    def build_executor(self) -> Executor:
        kind = self.executor_type
        cfg = self.executor
        if kind == "local":
            if cfg.get("python") is not None and cfg.get("venv_path") is not None:
                raise ValueError("[executor] python and venv_path are mutually exclusive")
            return LocalPython(
                workdir=(
                    _resolve_path(cfg["workdir"], base_dir=self.base_dir)
                    if cfg.get("workdir") is not None
                    else None
                ),
                python=(
                    _resolve_path(cfg["python"], base_dir=self.base_dir, follow_symlinks=False)
                    if cfg.get("python") is not None
                    else None
                ),
                venv_path=(
                    _resolve_path(cfg["venv_path"], base_dir=self.base_dir, follow_symlinks=False)
                    if cfg.get("venv_path") is not None
                    else None
                ),
                startup_timeout=float(cfg.get("startup_timeout", 30.0)),
            )
        if kind == "pyodide":
            return Pyodide(
                deno_executable=str(cfg.get("deno_executable", "deno")),
                deno_dir=(
                    _resolve_path(cfg["deno_dir"], base_dir=self.base_dir)
                    if cfg.get("deno_dir") is not None
                    else None
                ),
                sandbox=self.build_sandbox(),
                startup_timeout=float(cfg.get("startup_timeout", 120.0)),
            )
        if kind == "microsandbox":
            env = {str(k): str(v) for k, v in dict(cfg.get("env") or {}).items()}
            return MicrosandboxPython(
                image=str(cfg.get("image", "python:3.13-slim")),
                cpus=int(cfg.get("cpus", 1)),
                memory_mb=int(cfg.get("memory_mb", 1024)),
                network=cfg.get("network", "public"),
                sandbox=self.build_sandbox(),
                workspace=(
                    _resolve_path(cfg["workspace"], base_dir=self.base_dir)
                    if cfg.get("workspace") is not None
                    else None
                ),
                env=env,
                deno_executable=str(cfg.get("deno_executable", "deno")),
                deno_dir=(
                    _resolve_path(cfg["deno_dir"], base_dir=self.base_dir)
                    if cfg.get("deno_dir") is not None
                    else None
                ),
                startup_timeout=float(cfg.get("startup_timeout", 120.0)),
            )
        if kind == "modal":
            env = {str(k): str(v) for k, v in dict(cfg.get("env") or {}).items()}
            return ModalPython(
                app_name=str(cfg.get("app_name", "marionette")),
                sandbox_timeout=int(cfg.get("sandbox_timeout", 900)),
                startup_timeout=float(cfg.get("startup_timeout", 300.0)),
                sandbox=self.build_sandbox(),
                workspace=(
                    _resolve_path(cfg["workspace"], base_dir=self.base_dir)
                    if cfg.get("workspace") is not None
                    else None
                ),
                env=env,
            )
        if kind == "sprite":
            env = {str(k): str(v) for k, v in dict(cfg.get("env") or {}).items()}
            return SpritePython(
                token=cfg.get("token"),
                startup_timeout=float(cfg.get("startup_timeout", 300.0)),
                sandbox=self.build_sandbox(),
                workspace=(
                    _resolve_path(cfg["workspace"], base_dir=self.base_dir)
                    if cfg.get("workspace") is not None
                    else None
                ),
                env=env,
            )
        if kind == "remote":
            url = cfg.get("url")
            if not url:
                raise ValueError("[executor] type='remote' requires 'url'")
            token = cfg.get("auth_token")
            if not token:
                raise ValueError("[executor] type='remote' requires 'auth_token'")
            return RemotePython(
                url=str(url),
                token=str(token),
                startup_timeout=float(cfg.get("startup_timeout", 30.0)),
            )
        raise ValueError(f"Unsupported executor type: {kind!r}")

    def executor_factory(self) -> Callable[[], Executor]:
        return self.build_executor


class ConfiguredRuntime:
    """Async context manager pairing a manifest-built Runtime with its configured Executor."""

    def __init__(self, config: WorkspaceConfig) -> None:
        self.config = config
        self.runtime = config.build_runtime()

    async def __aenter__(self) -> Self:
        try:
            await self.runtime.start()
        except BaseException:
            close_storage = getattr(self.runtime.storage, "close", None)
            if callable(close_storage):
                close_storage()
            raise
        return self

    async def __aexit__(self, *_exc: object) -> None:
        try:
            await self.runtime.close()
        finally:
            close_storage = getattr(self.runtime.storage, "close", None)
            if callable(close_storage):
                close_storage()

    def session(
        self,
        *,
        executor: Executor | None = None,
        timeout: float | None = None,
        sync_deps: bool | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> Session:
        return self.runtime.session(
            executor=self.config.build_executor() if executor is None else executor,
            timeout=timeout,
            sync_deps=self.config.sync_deps if sync_deps is None else sync_deps,
            context=context,
        )

    def agent_session(
        self,
        *,
        executor: Executor | None = None,
        timeout: float = TOOL_TIMEOUT_SECONDS,
        sync_deps: bool | None = None,
        include_events: bool = False,
        tool_name: str = "python_code",
        tool_description: str | None = None,
        reset_tool_name: str = "reset_session",
        context: Mapping[str, Any] | None = None,
        output_budget: OutputBudget | None = None,
    ) -> AgentSession:
        return self.runtime.agent_session(
            executor=self.config.build_executor() if executor is None else executor,
            timeout=timeout,
            sync_deps=self.config.sync_deps if sync_deps is None else sync_deps,
            include_events=include_events,
            tool_name=tool_name,
            tool_description=tool_description,
            reset_tool_name=reset_tool_name,
            context=context,
            output_budget=self.config.output_budget if output_budget is None else output_budget,
        )
