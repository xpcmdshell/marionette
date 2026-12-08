from __future__ import annotations

import asyncio
import inspect
import keyword
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from types import MappingProxyType
from typing import Any, Protocol, runtime_checkable

_EMPTY_METADATA: Mapping[str, Any] = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class ToolRequest:
    name: str
    arguments: dict[str, Any]
    request_id: str | None = None


@dataclass(frozen=True, slots=True)
class ToolContext:
    caller: str
    session_id: str
    execution_id: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_METADATA)


@dataclass(frozen=True, slots=True)
class ToolResult:
    value: Any


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    parameters: tuple[str, ...] = ()
    required: tuple[str, ...] = ()
    description: str = ""
    tags: tuple[str, ...] = ()
    namespace_description: str = ""
    signature: str = ""
    parameter_docs: dict[str, Any] = field(default_factory=dict)


ToolMiddleware = Callable[
    [ToolRequest, ToolContext, Callable[[ToolRequest, ToolContext], Awaitable[ToolResult]]],
    Awaitable[ToolResult],
]


@runtime_checkable
class ToolProvider(Protocol):
    namespace: str

    async def specs(self) -> list[ToolSpec]: ...

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult: ...


_TOOL_NAMESPACE_RESERVED = frozenset({"call", "list", "search"})
_TOOL_METHOD_RESERVED = frozenset({"list"})
_TOOL_PARAMETER_RESERVED = frozenset({"self"})


def _validate_tool_binding_names(specs: Sequence[ToolSpec]) -> None:
    seen: set[tuple[str, str]] = set()
    for spec in specs:
        if "." not in spec.name:
            raise ValueError(f"Tool name {spec.name!r} must include a namespace and method")
        namespace, method = spec.name.rsplit(".", 1)
        for label, value in (("namespace", namespace), ("method", method)):
            if not value.isidentifier() or value.startswith("_") or keyword.iskeyword(value):
                raise ValueError(
                    f"Tool binding {spec.name!r} has invalid {label} {value!r}; "
                    "tool binding names must be valid Python identifiers"
                )
        for parameter in spec.parameters:
            if (
                not parameter.isidentifier()
                or parameter.startswith("_")
                or keyword.iskeyword(parameter)
                or parameter in _TOOL_PARAMETER_RESERVED
            ):
                raise ValueError(
                    f"Tool binding {spec.name!r} has invalid parameter {parameter!r}; "
                    "tool binding parameters must be valid Python identifiers"
                )
        if namespace in _TOOL_NAMESPACE_RESERVED:
            raise ValueError(f"Tool namespace {namespace!r} in {spec.name!r} is reserved")
        if method in _TOOL_METHOD_RESERVED:
            raise ValueError(f"Tool method {method!r} in {spec.name!r} is reserved")
        binding = (namespace, method)
        if binding in seen:
            raise ValueError(f"Duplicate tool binding name: {namespace}.{method}")
        seen.add(binding)


def _spec_record(spec: ToolSpec) -> dict[str, Any]:
    record = asdict(spec)
    if not record.get("signature"):
        record.pop("signature", None)
    if not record.get("parameter_docs"):
        record.pop("parameter_docs", None)
    return record


class ToolRegistry:
    def __init__(
        self, providers: Sequence[ToolProvider], middleware: Sequence[ToolMiddleware]
    ) -> None:
        self.providers = tuple(providers)
        self.middleware = tuple(middleware)
        self._routes: dict[str, ToolProvider] = {}
        self._ready: asyncio.Future[dict[str, Any]] | None = None
        self._owner: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def _own_providers(self) -> None:
        assert self._ready is not None
        try:
            specs = []
            for provider in self.providers:
                discovered = await provider.specs()
                specs.extend(discovered)
                for spec in discovered:
                    if spec.name in self._routes:
                        raise ValueError(f"Duplicate tool: {spec.name}")
                    self._routes[spec.name] = provider
            _validate_tool_binding_names(specs)
            self._ready.set_result({"tools": [_spec_record(spec) for spec in specs]})
            await self._stop.wait()
        except asyncio.CancelledError:
            if not self._ready.done():
                self._ready.cancel()
        except Exception as exc:
            if not self._ready.done():
                self._ready.set_exception(exc)
            else:
                raise
        finally:
            errors = []
            for provider in reversed(self.providers):
                close = getattr(provider, "close", None)
                if close is not None:
                    try:
                        result = close()
                        if inspect.isawaitable(result):
                            await result
                    except Exception as exc:
                        errors.append(exc)
            if errors:
                raise ExceptionGroup("Failed to close tool providers", errors)

    async def manifest(self) -> dict[str, Any]:
        if self._stop.is_set():
            raise RuntimeError("Tool registry is closed")
        if self._owner is None:
            self._ready = asyncio.get_running_loop().create_future()
            # MCP transport scopes must be opened and closed by the same task.
            self._owner = asyncio.create_task(self._own_providers())
        assert self._ready is not None
        return await asyncio.shield(self._ready)

    async def call(self, request: ToolRequest, context: ToolContext) -> Any:
        await self.manifest()

        async def provider_call(
            inner_request: ToolRequest, inner_context: ToolContext
        ) -> ToolResult:
            provider = self._routes.get(inner_request.name)
            if provider is None:
                raise LookupError(f"Tool not found: {inner_request.name}")
            return await provider.call(inner_request, inner_context)

        call_next = provider_call
        for middleware in reversed(self.middleware):
            next_call = call_next

            async def wrapped(
                inner_request: ToolRequest,
                inner_context: ToolContext,
                *,
                current_middleware: ToolMiddleware = middleware,
                current_next: Callable[
                    [ToolRequest, ToolContext], Awaitable[ToolResult]
                ] = next_call,
            ) -> ToolResult:
                return await current_middleware(inner_request, inner_context, current_next)

            call_next = wrapped

        return (await call_next(request, context)).value

    async def close(self) -> None:
        self._stop.set()
        if self._owner is not None:
            if self._ready is not None and not self._ready.done():
                self._owner.cancel()
            await asyncio.shield(self._owner)
