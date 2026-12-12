from __future__ import annotations

import importlib
import inspect
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from marionette.tools import (
    PythonToolProvider,
    ToolMiddleware,
    ToolProvider,
    ToolRegistry,
    load_tool_providers,
)
from marionette.tools.providers import _tool_metadata

type LocalTool = ToolProvider | Callable[..., Any]
type LocalTools = LocalTool | Sequence[LocalTool] | Mapping[str, Sequence[Callable[..., Any]]]


def _normalize_local_providers(providers: LocalTools) -> tuple[ToolProvider, ...]:
    if isinstance(providers, Mapping):
        groups = []
        for namespace, functions in providers.items():
            if not isinstance(namespace, str) or not namespace.isidentifier():
                raise ValueError(f"Invalid tool namespace: {namespace!r}")
            if isinstance(functions, (str, bytes)) or not isinstance(functions, Sequence):
                raise TypeError(f"Expected a sequence of functions for namespace {namespace!r}")
            for function in functions:
                metadata = _tool_metadata(function)
                if metadata is None or metadata.namespace is None:
                    continue
                if metadata.namespace != namespace:
                    raise ValueError(
                        f"Tool {metadata.name!r} declares namespace {metadata.namespace!r}, "
                        f"not {namespace!r}"
                    )
            groups.append(PythonToolProvider(namespace, functions))
        return tuple(groups)

    if isinstance(providers, ToolProvider) or callable(providers):
        items = (providers,)
    elif isinstance(providers, Sequence) and not isinstance(providers, (str, bytes)):
        items = providers
    else:
        raise TypeError("Expected a provider, a function, a sequence or a namespace mapping")

    resolved: list[ToolProvider] = []
    grouped: dict[str, PythonToolProvider] = {}
    for item in items:
        if isinstance(item, ToolProvider):
            resolved.append(item)
            continue
        if not callable(item):
            raise TypeError(
                f"Expected a Python function or Marionette provider, got {type(item).__name__}. "
                "Pass the original function before a framework converts it to a tool."
            )
        metadata = _tool_metadata(item)
        namespace = metadata.namespace if metadata is not None else None
        if namespace is None:
            namespace = "app"
        if namespace not in grouped:
            grouped[namespace] = PythonToolProvider(namespace)
            resolved.append(grouped[namespace])
        grouped[namespace].tool(item)
    return tuple(resolved)


@dataclass(frozen=True, slots=True)
class ToolConfig:
    """Choose where explicit tools come from, without initializing their providers.

    ``local`` retains application objects. ``directory`` and ``factory`` describe
    portable sources that are resolved only on the host executing the tools.
    """

    _providers: tuple[ToolProvider, ...] | None = field(default=None, repr=False)
    _middleware: tuple[ToolMiddleware, ...] = field(default=(), repr=False)
    _directories: tuple[Path, ...] = ()
    _factory_name: str | None = None

    @classmethod
    def local(
        cls,
        providers: LocalTools = (),
        *,
        middleware: Sequence[ToolMiddleware] = (),
    ) -> ToolConfig:
        """Keep tools in the application process.

        Plain functions use tools.app. Group functions by passing a mapping of
        namespace to functions, or mix @tool functions and providers in a list.
        """
        normalized_providers = _normalize_local_providers(providers)
        if isinstance(middleware, (str, bytes)) or not isinstance(middleware, Sequence):
            raise TypeError("middleware must be a sequence of ToolMiddleware callables")
        return cls(_providers=normalized_providers, _middleware=tuple(middleware))

    @classmethod
    def directory(cls, path: str | Path, *additional_paths: str | Path) -> ToolConfig:
        """Load declarative tool definitions from existing directories in order."""
        directories = tuple(
            Path(source).expanduser().resolve() for source in (path, *additional_paths)
        )
        for directory in directories:
            if not directory.is_dir():
                raise ValueError(
                    f"Tool directory does not exist or is not a directory: {directory}"
                )
        return cls(_directories=directories)

    @classmethod
    def factory(cls, reference: str) -> ToolConfig:
        """Load a module:callable factory on the tool host when its session starts.

        The factory may return a ToolRegistry directly or awaitably. Its module
        must already be available on that host, for example in a staged workspace.
        """
        if not isinstance(reference, str):
            raise TypeError("Tool factory reference must be a string")
        module, separator, attribute = reference.partition(":")
        if (
            not separator
            or not all(part.isidentifier() for part in module.split("."))
            or not attribute.isidentifier()
        ):
            raise ValueError("Tool factory must name an importable module:callable")
        return cls(_factory_name=reference)

    @property
    def local_only(self) -> bool:
        """Whether this configuration contains application-local objects."""
        return self._providers is not None

    @property
    def directories(self) -> tuple[Path, ...]:
        return self._directories

    @property
    def factory_name(self) -> str | None:
        return self._factory_name

    async def _create_registry(self) -> ToolRegistry:
        if self._factory_name is not None:
            module, _, attribute = self._factory_name.partition(":")
            factory = getattr(importlib.import_module(module), attribute)
            registry = factory()
            if inspect.isawaitable(registry):
                registry = await registry
            if not isinstance(registry, ToolRegistry):
                raise TypeError("Tool factory must return a ToolRegistry")
            return registry
        providers = (
            self._providers
            if self._providers is not None
            else tuple(
                provider
                for directory in self._directories
                for provider in load_tool_providers(directory)
            )
        )
        return ToolRegistry(providers, self._middleware)
