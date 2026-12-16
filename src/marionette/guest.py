"""Portable guest runtime shared by native Python and Pyodide workers.

This module deliberately imports only the Python standard library.  The host
side supplies the asynchronous ``host_call`` and package installer callbacks;
all storage, tool policy, and dependency policy therefore remain on the host.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import builtins
import contextlib
import inspect
import io
import json
import pathlib
import traceback
from collections.abc import Callable, Mapping
from typing import Any

_BYTES_TAG = "__marionette_bytes__"


def encode_wire(value: Any) -> Any:
    """Convert values for JSON-facing APIs and guest artifact files.

    Binary values are tagged, containers are copied, and tuples and sets become
    arrays. Internal executor messages use the separate MessagePack codec.
    """

    if isinstance(value, (bytes, bytearray, memoryview)):
        return {_BYTES_TAG: base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, Mapping):
        return {str(key): encode_wire(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [encode_wire(item) for item in value]
    return value


def decode_wire(value: Any) -> Any:
    """Decode values produced by :func:`encode_wire`."""

    if isinstance(value, dict):
        if set(value) == {_BYTES_TAG}:
            encoded = value[_BYTES_TAG]
            if not isinstance(encoded, str):
                raise TypeError("wire bytes payload must be a base64 string")
            return base64.b64decode(encoded.encode("ascii"), validate=True)
        return {key: decode_wire(item) for key, item in value.items()}
    if isinstance(value, list):
        return [decode_wire(item) for item in value]
    return value


class HostCallError(RuntimeError):
    """Structured error returned by the host policy/operation boundary."""

    def __init__(self, kind: str, message: str, traceback_text: str | None = None) -> None:
        self.kind = str(kind or "host_error")
        self.message = str(message)
        self.traceback = traceback_text if traceback_text is None else str(traceback_text)
        super().__init__(self.message)

    def as_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "message": self.message, "traceback": self.traceback}


async def _await_if_needed(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _identifier(value: str) -> str:
    normalized = "".join(
        character if character.isalnum() or character == "_" else "_" for character in value
    )
    if not normalized or not (normalized[0].isalpha() or normalized[0] == "_"):
        normalized = "_" + normalized
    return normalized


def _callable_summary(method: str, tool: Mapping[str, Any]) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "name": method,
        "description": tool.get("description") or "",
        "parameters": list(tool.get("parameters") or []),
        "required": list(tool.get("required") or []),
        "tags": list(tool.get("tags") or []),
    }
    signature = tool.get("signature")
    if signature:
        summary["signature"] = str(signature)
    parameter_docs = tool.get("parameter_docs")
    if isinstance(parameter_docs, Mapping) and parameter_docs:
        summary["parameter_docs"] = dict(parameter_docs)
    return summary


def tool_groups(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group flat tool manifest records by namespace for discovery surfaces."""

    groups: dict[str, dict[str, Any]] = {}
    for record in records:
        name = str(record.get("name") or "")
        if "." not in name:
            continue
        namespace, method = name.rsplit(".", 1)
        group = groups.setdefault(
            namespace,
            {
                "name": namespace,
                "description": record.get("namespace_description") or "",
                "tags": [],
                "callables": [],
            },
        )
        for tag in list(record.get("tags") or []):
            if tag not in group["tags"]:
                group["tags"].append(tag)
        group["callables"].append(_callable_summary(method, record))
    return [groups[name] for name in sorted(groups)]


def search_tools(
    records: list[dict[str, Any]], query: str, limit: int = 10
) -> list[dict[str, Any]]:
    """Search tool groups using deterministic token-substring scoring."""

    tokens = {part.lower() for part in str(query).replace("_", " ").split() if part}
    if not tokens:
        return []
    matches: list[tuple[int, str, dict[str, Any]]] = []
    for group in tool_groups(records):
        callable_names = " ".join(callable_.get("name") or "" for callable_ in group["callables"])
        text = " ".join(
            (
                group["name"],
                group.get("description") or "",
                " ".join(group.get("tags") or []),
                callable_names,
                " ".join(callable_.get("description") or "" for callable_ in group["callables"]),
            )
        ).lower()
        score = sum(1 for token in tokens if token in text)
        if score:
            matches.append((score, group["name"], group))
    matches.sort(key=lambda item: (-item[0], item[1]))
    return [group for _, _, group in matches[: max(0, int(limit))]]


class _EventWriter(io.TextIOBase):
    def __init__(self, emit: Callable[[str, dict[str, Any]], Any], kind: str) -> None:
        self._emit = emit
        self._kind = kind

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        text = str(text)
        if text:
            self._emit(self._kind, {"text": text})
        return len(text)


class _Tools:
    def __init__(self, guest: Guest, records: builtins.list[dict[str, Any]]) -> None:
        self._guest = guest
        self._records = records
        self._install_bindings()

    async def call(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        return await self._guest.call_host(
            "tools", "call", {"name": name, "arguments": dict(arguments or {})}
        )

    async def list(self) -> builtins.list[dict[str, Any]]:
        return list(await self._guest.call_host("tools", "list", {}))

    async def search(self, query: str, limit: int = 10) -> builtins.list[dict[str, Any]]:
        return list(
            await self._guest.call_host("tools", "search", {"query": query, "limit": limit})
        )

    def _install_bindings(self) -> None:
        namespaces: dict[str, list[dict[str, Any]]] = {}
        for record in self._records:
            name = str(record.get("name") or "")
            if "." not in name:
                continue
            namespace, method = name.rsplit(".", 1)
            namespaces.setdefault(namespace, []).append({**record, "_method": method})
        for namespace, records in namespaces.items():
            setattr(self, _identifier(namespace), _ToolNamespace(self._guest, records))


class _ToolNamespace:
    def __init__(self, guest: Guest, records: builtins.list[dict[str, Any]]) -> None:
        self._guest = guest
        self._records = records
        self._namespace = str(records[0].get("name", "")).rsplit(".", 1)[0] if records else ""
        for record in records:
            setattr(self, _identifier(str(record["_method"])), self._make_binding(record))

    async def list(self) -> builtins.list[dict[str, Any]]:
        groups = await self._guest.tools.list()
        for group in groups:
            if group.get("name") == self._namespace:
                return list(group.get("callables") or [])
        return []

    def _make_binding(self, record: dict[str, Any]) -> Callable[..., Any]:
        name = str(record["name"])
        parameters = [str(item) for item in list(record.get("parameters") or [])]
        required = {str(item) for item in list(record.get("required") or [])}
        ordered_parameters = [parameter for parameter in parameters if parameter in required] + [
            parameter for parameter in parameters if parameter not in required
        ]
        guest = self._guest

        async def binding(*args: Any, **kwargs: Any) -> Any:
            if len(args) > len(ordered_parameters):
                raise TypeError(
                    f"{name}() takes at most {len(ordered_parameters)} positional arguments ({len(args)} given)"
                )
            arguments = dict(kwargs)
            for parameter, value in zip(ordered_parameters, args, strict=False):
                if parameter in arguments:
                    raise TypeError(f"{name}() got multiple values for argument {parameter!r}")
                # Keep explicit None.  It is a meaningful value for optional
                # tool parameters and must not be silently dropped.
                arguments[parameter] = value
            missing = sorted(required.difference(arguments))
            if missing:
                if len(missing) == 1:
                    raise TypeError(f"{name}() missing required argument: {missing[0]!r}")
                raise TypeError(
                    f"{name}() missing required arguments: {', '.join(repr(item) for item in missing)}"
                )
            return await guest.call_host("tools", "call", {"name": name, "arguments": arguments})

        binding.__name__ = _identifier(name.rsplit(".", 1)[-1])
        binding.__doc__ = (
            str(record.get("description") or "")
            + f"\n\nEquivalent: await tools.call('{name}', ...)"
        ).strip()
        import inspect as _inspect

        signature_parameters = [
            _inspect.Parameter(
                parameter,
                _inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=_inspect.Parameter.empty if parameter in required else None,
            )
            for parameter in ordered_parameters
        ]
        binding_fn: Any = binding
        binding_fn.__signature__ = _inspect.Signature(signature_parameters)
        return binding


class _Artifacts:
    def __init__(self, guest: Guest, root: pathlib.Path) -> None:
        self._guest = guest
        self.path = str(root)
        root.mkdir(parents=True, exist_ok=True)

    def _path_for(self, name: str) -> pathlib.Path:
        root = pathlib.Path(self.path).resolve()
        candidate = (root / str(name)).resolve()
        if root != candidate and root not in candidate.parents:
            raise ValueError(f"artifact path escapes root: {name!r}")
        return candidate

    @staticmethod
    def _write_staged(candidate: pathlib.Path, data: Any) -> None:
        candidate.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, (bytes, bytearray, memoryview)):
            candidate.write_bytes(bytes(data))
        elif isinstance(data, (dict, list, tuple)):
            candidate.write_text(json.dumps(encode_wire(data), indent=2), encoding="utf-8")
        else:
            candidate.write_text(str(data), encoding="utf-8")

    async def save_file(
        self,
        path: str | pathlib.Path,
        *,
        name: str | None = None,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> Any:
        """Read a guest-local file and save its bytes through the artifact boundary."""
        source = pathlib.Path(path)
        return await self.save(
            source.name if name is None else name,
            source.read_bytes(),
            description=description,
            metadata=metadata,
        )

    async def save(
        self, name: str, data: Any, description: str = "", metadata: dict[str, Any] | None = None
    ) -> Any:
        self._write_staged(self._path_for(name), data)
        return await self._guest.call_host(
            "artifacts",
            "save",
            {
                "name": name,
                "data": data,
                "description": description,
                "metadata": dict(metadata or {}),
            },
        )

    async def load(self, name: str) -> Any:
        data = await self._guest.call_host("artifacts", "load", {"name": name})
        self._write_staged(self._path_for(name), data)
        return data

    async def list(self) -> Any:
        return await self._guest.call_host("artifacts", "list", {})

    async def search(
        self,
        pattern: str = "**",
        prefix: str | None = None,
        metadata: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> Any:
        return await self._guest.call_host(
            "artifacts",
            "search",
            {
                "pattern": pattern,
                "prefix": prefix,
                "metadata": dict(metadata or {}),
                "limit": limit,
            },
        )

    async def get(self, name: str) -> Any:
        return await self._guest.call_host("artifacts", "get", {"name": name})

    async def exists(self, name: str) -> Any:
        return await self._guest.call_host("artifacts", "exists", {"name": name})

    async def delete(self, name: str) -> Any:
        return await self._guest.call_host("artifacts", "delete", {"name": name})

    async def export(self, name: str) -> Any:
        record = await self._guest.call_host("artifacts", "export", {"name": name})
        if isinstance(record, dict) and "data" in record:
            self._write_staged(self._path_for(name), record["data"])
        return record

    async def import_artifact(self, record: dict[str, Any], overwrite: bool = False) -> Any:
        return await self._guest.call_host(
            "artifacts", "import", {"record": dict(record), "overwrite": overwrite}
        )


class _Workflows:
    _reserved_names = frozenset(
        {
            "call",
            "create",
            "delete",
            "export",
            "get",
            "history",
            "import_workflow",
            "invoke",
            "list",
            "refresh",
            "search",
            "update",
        }
    )

    def __init__(self, guest: Guest, records: builtins.list[dict[str, Any]]) -> None:
        self._guest = guest
        self._records: builtins.list[dict[str, Any]] = []
        self._generated_binding_names: set[str] = set()
        self._install_generated_bindings(records)

    def _install_generated_bindings(self, records: builtins.list[dict[str, Any]]) -> None:
        self._records = [dict(record) for record in records]
        next_names: set[str] = set()
        for workflow in self._records:
            name = str(workflow.get("name") or "")
            if not name.isidentifier() or name.startswith("_") or name in self._reserved_names:
                continue
            next_names.add(name)
            setattr(self, name, self._make_binding(workflow))
        for stale in sorted(self._generated_binding_names - next_names):
            if hasattr(self, stale):
                delattr(self, stale)
        self._generated_binding_names = next_names

    def __getattr__(self, name: str) -> Any:
        # The host workflow library can change after worker startup.  Resolve
        # valid names lazily instead of requiring a manifest refresh/reset.
        if name.startswith("_") or name in self._reserved_names or not name.isidentifier():
            raise AttributeError(name)
        return self._make_binding({"name": name})

    def _make_binding(self, workflow: dict[str, Any]) -> Callable[..., Any]:
        owner = self
        name = str(workflow["name"])
        schema = dict(workflow.get("input_schema") or {})
        properties = list(dict(schema.get("properties") or {}).keys())
        required = {str(item) for item in list(schema.get("required") or [])}
        ordered_properties = [
            property_name for property_name in properties if property_name in required
        ] + [property_name for property_name in properties if property_name not in required]

        async def binding(*args: Any, **kwargs: Any) -> Any:
            if len(args) > len(ordered_properties):
                raise TypeError(
                    f"{name}() takes at most {len(ordered_properties)} positional arguments ({len(args)} given)"
                )
            call_kwargs = dict(kwargs)
            for parameter, value in zip(ordered_properties, args, strict=False):
                if parameter in call_kwargs:
                    raise TypeError(f"{name}() got multiple values for argument {parameter!r}")
                call_kwargs[parameter] = value
            missing = sorted(required.difference(call_kwargs))
            if missing:
                raise TypeError(
                    f"{name}() missing required arguments: {', '.join(repr(item) for item in missing)}"
                )
            return await owner.invoke(name, **call_kwargs)

        binding.__name__ = name
        binding.__doc__ = (
            str(workflow.get("description") or "")
            + f"\n\nEquivalent: await workflows.invoke('{name}', ...)"
        ).strip()
        return binding

    async def refresh(self) -> None:
        self._install_generated_bindings(list(await self.list()))

    async def create(
        self, name: str, source: str, description: str = "", tags: builtins.list[str] | None = None
    ) -> Any:
        created = await self._guest.call_host(
            "workflows",
            "create",
            {"name": name, "source": source, "description": description, "tags": list(tags or [])},
        )
        await self.refresh()
        return created

    async def update(
        self,
        name: str,
        source: str | None = None,
        description: str | None = None,
        tags: builtins.list[str] | None = None,
        expected_version: int | None = None,
    ) -> Any:
        updated = await self._guest.call_host(
            "workflows",
            "update",
            {
                "name": name,
                "source": source,
                "description": description,
                "tags": None if tags is None else list(tags),
                "expected_version": expected_version,
            },
        )
        await self.refresh()
        return updated

    async def history(self, name: str) -> Any:
        return await self._guest.call_host("workflows", "history", {"name": name})

    async def export(self, name: str, version: int | None = None) -> Any:
        return await self._guest.call_host(
            "workflows", "export", {"name": name, "version": version}
        )

    async def import_workflow(self, record: dict[str, Any], overwrite: bool = False) -> Any:
        imported = await self._guest.call_host(
            "workflows", "import", {"record": dict(record), "overwrite": overwrite}
        )
        await self.refresh()
        return imported

    async def search(self, query: str, limit: int = 5) -> Any:
        return await self._guest.call_host("workflows", "search", {"query": query, "limit": limit})

    async def get(self, name: str) -> Any:
        return await self._guest.call_host("workflows", "get", {"name": name})

    async def list(self) -> Any:
        return await self._guest.call_host("workflows", "list", {})

    async def delete(self, name: str) -> Any:
        deleted = await self._guest.call_host("workflows", "delete", {"name": name})
        await self.refresh()
        return deleted

    async def invoke(self, workflow_name: str, **kwargs: Any) -> Any:
        workflow = await self.get(workflow_name)
        if workflow is None:
            raise ValueError(f"Workflow not found: {workflow_name}")
        source = workflow.get("source") if isinstance(workflow, Mapping) else None
        if not source:
            raise ValueError(f"Workflow has no source: {workflow_name}")
        namespace = {
            **self._guest._bindings,
            "__name__": f"__marionette_workflow_{_identifier(workflow_name)}__",
        }
        exec(str(source), namespace, namespace)
        run = namespace.get("run")
        if not callable(run):
            raise ValueError(f"Workflow {workflow_name} has no run() function")
        return await _await_if_needed(run(**kwargs))


class _Deps:
    def __init__(self, guest: Guest) -> None:
        self._guest = guest

    async def list(self) -> Any:
        return await self._guest.call_host("deps", "list", {})

    async def status(self) -> Any:
        return await self._guest.call_host("deps", "status", {})

    async def add(self, package: str) -> Any:
        normalized = await self._guest.call_host("deps", "add", {"package": package})
        return await self._guest.install_packages([str(normalized)])

    async def remove(self, package: str) -> Any:
        return await self._guest.call_host("deps", "remove", {"package": package})

    async def sync(self) -> Any:
        packages = await self._guest.call_host("deps", "sync", {})
        return await self._guest.install_packages(
            [str(package) for package in list(packages or [])]
        )


class Guest:
    """One persistent, host-mediated Python execution environment."""

    def __init__(
        self,
        manifest: Mapping[str, Any],
        *,
        host_call: Callable[[str, str, dict[str, Any]], Any],
        install_packages: Callable[[list[str]], Any] | None = None,
        prepare_result: Callable[[Any], Any],
        emit: Callable[[str, dict[str, Any]], Any] | None = None,
        artifact_path: str | pathlib.Path | None = None,
        propagate_fatal_task_exceptions: bool = False,
    ) -> None:
        namespaces = frozenset(manifest["namespaces"])
        self._host_call = host_call
        self._install_packages_callback = install_packages if "deps" in namespaces else None
        self._prepare_result = prepare_result
        self._emit_callback = emit or (lambda _kind, _data: None)
        # Only native workers can fail-stop at an isolated process boundary.
        # Pyodide keeps its existing behavior by leaving this disabled.
        self._propagate_fatal_task_exceptions = bool(propagate_fatal_task_exceptions)
        self.tools = _Tools(self, [dict(record) for record in manifest["tools"]])
        # Workflows get fresh globals with the same bindings, not session variables.
        self._bindings: dict[str, Any] = {"tools": self.tools}
        if "artifacts" in namespaces:
            root = pathlib.Path(artifact_path or (pathlib.Path.cwd() / ".marionette" / "artifacts"))
            self._bindings["artifacts"] = _Artifacts(self, root)
        if "workflows" in namespaces:
            self._bindings["workflows"] = _Workflows(self, manifest["workflows"])
        if "deps" in namespaces:
            self._bindings["deps"] = _Deps(self)
        self._globals = {"__name__": "__marionette_guest__", **self._bindings}

    async def call_host(self, target: str, method: str, kwargs: dict[str, Any]) -> Any:
        return await _await_if_needed(self._host_call(str(target), str(method), dict(kwargs)))

    async def install_packages(self, packages: list[str]) -> Any:
        if self._install_packages_callback is None:
            raise PermissionError("The deps namespace is disabled")
        return await _await_if_needed(self._install_packages_callback(list(packages)))

    def _emit(self, kind: str, data: dict[str, Any]) -> None:
        result = self._emit_callback(kind, data)
        # Output callbacks are synchronous at the transport edge.  Do not
        # leave callback awaitables as detached tasks in the guest loop.
        if inspect.isawaitable(result) and hasattr(result, "close"):
            result.close()

    async def _drain_guest_tasks(self, baseline: set[asyncio.Task[Any]]) -> None:
        current = asyncio.current_task()
        while True:
            pending = [
                task
                for task in asyncio.all_tasks()
                if task not in baseline and task is not current and not task.done()
            ]
            if not pending:
                return
            for task in pending:
                task.cancel()
            results = await asyncio.gather(*pending, return_exceptions=True)
            if self._propagate_fatal_task_exceptions:
                for result in results:
                    if isinstance(result, BaseException) and not isinstance(
                        result, (Exception, asyncio.CancelledError)
                    ):
                        raise result
            # Finalizers can create tasks of their own. Drain those before another run.

    async def _execute_code(self, code: str) -> Any:
        tree = ast.parse(str(code), filename="<marionette>", mode="exec")
        has_value = bool(tree.body and isinstance(tree.body[-1], ast.Expr))
        if has_value:
            expression = tree.body[-1].value
            tree.body[-1] = ast.copy_location(
                ast.Assign(
                    targets=[ast.Name(id="__marionette_last_value__", ctx=ast.Store())],
                    value=expression,
                ),
                tree.body[-1],
            )
            ast.fix_missing_locations(tree)
        compiled = compile(tree, "<marionette>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
        result = eval(compiled, self._globals, self._globals)
        if inspect.isawaitable(result):
            await result
        return self._globals.pop("__marionette_last_value__", None) if has_value else None

    async def execute(
        self,
        code: str,
        *,
        request_id: str,
        output: tuple[io.TextIOBase, io.TextIOBase] | None = None,
    ) -> dict[str, Any]:
        del request_id
        baseline = set(asyncio.all_tasks())
        # Native workers capture file descriptors so Python and child processes
        # share one output stream. Pyodide uses callbacks instead.
        stdout, stderr = (
            output
            if output is not None
            else (
                _EventWriter(self._emit, "stdout"),
                _EventWriter(self._emit, "stderr"),
            )
        )
        value: Any = None
        error: dict[str, Any] | None = None
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            try:
                # Self-cancellation must cancel this execution, not the worker's command loop.
                value = await asyncio.create_task(self._execute_code(code))
            except HostCallError as exc:
                error = exc.as_dict()
            except (Exception, asyncio.CancelledError) as exc:
                error = {
                    "kind": "execution",
                    "message": str(exc) or type(exc).__name__,
                    "traceback": traceback.format_exc(),
                }
            finally:
                try:
                    await self._drain_guest_tasks(baseline)
                finally:
                    stdout.flush()
                    stderr.flush()
        return {
            "status": "error" if error is not None else "ok",
            "value": self._prepare_result(value) if error is None else None,
            "error": error,
        }


__all__ = [
    "Guest",
    "HostCallError",
    "decode_wire",
    "encode_wire",
    "search_tools",
    "tool_groups",
]
