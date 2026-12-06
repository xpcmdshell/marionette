from __future__ import annotations

import importlib
import inspect
from collections.abc import Callable, Sequence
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


def _normalize_local_providers(
    providers: ToolProvider | Callable[..., Any] | Sequence[ToolProvider | Callable[..., Any]],
) -> tuple[ToolProvider, ...]:
    if isinstance(providers, ToolProvider) or _tool_metadata(providers) is not None:
        items: Sequence[Any] = (providers,)
    elif isinstance(providers, (str, bytes)) or not isinstance(providers, Sequence):
        raise TypeError(
            "providers must be a ToolProvider, a @tool-decorated function, "
            "or a sequence of providers and @tool-decorated functions"
        )
    else:
        items = providers

    resolved: list[ToolProvider] = []
    grouped: dict[str, PythonToolProvider] = {}
    for item in items:
        meta = _tool_metadata(item)
        if meta is not None and callable(item):
            provider = grouped.get(meta.namespace)
            if provider is None:
                provider = PythonToolProvider(meta.namespace)
                grouped[meta.namespace] = provider
                resolved.append(provider)
            provider._register(meta.name, item, description=meta.description, tags=meta.tags)
        elif isinstance(item, ToolProvider):
            resolved.append(item)
        else:
            raise TypeError(
                f"ToolConfig.local() entries must be ToolProvider instances or @tool-decorated "
                f"functions, got {type(item).__name__}"
            )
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
        providers: ToolProvider
        | Callable[..., Any]
        | Sequence[ToolProvider | Callable[..., Any]] = (),
        *,
        middleware: Sequence[ToolMiddleware] = (),
    ) -> ToolConfig:
        """Keep live providers, @tool functions, and middleware in the application process."""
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
