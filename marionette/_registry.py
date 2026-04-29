"""
Tool registry – discover, adapt, and invoke tools from heterogeneous providers.

Providers supported out of the box
------------------------------------
- Python callables (``register``)
- MCP servers  (``from_mcp``)        – stdio or HTTP transport
- CLI commands  (``from_cli``)
- HTTP / OpenAPI endpoints (``from_http``)

All tools are normalised into a ``Tool`` descriptor so the session can call
them uniformly via ``session.call_tool(name, **kwargs)``.

Adapters are pluggable: implement ``ToolAdapter`` and pass instances to
``ToolRegistry(adapters=[...])``.
"""

from __future__ import annotations

import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, Protocol, runtime_checkable


# ---------------------------------------------------------------------------
# Tool descriptor
# ---------------------------------------------------------------------------


@dataclass
class Tool:
    """
    Normalised description of a callable tool.

    Attributes
    ----------
    name:
        Unique identifier within the registry.  MCP tools are namespaced as
        ``<prefix>/<tool_name>`` when ``from_mcp(prefix=…)`` is used.
    description:
        Human / model-readable description of what the tool does.
    parameters:
        JSON Schema object for the tool's input.  Derived automatically
        from the signature when registering Python callables.
    fn:
        Async callable ``(**kwargs) -> Any`` that executes the tool.
        Adapters must surface both sync and async sources as async callables.
    tags:
        Arbitrary key-value metadata for filtering / routing.
    """

    name: str
    description: str
    parameters: dict[str, Any]   # JSON Schema
    fn: Callable[..., Any]        # always async inside the runtime
    tags: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Adapter protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class ToolAdapter(Protocol):
    """
    Pluggable provider that exposes one or more tools.

    The runtime calls ``load()`` once during ``Runtime.__enter__`` and
    ``unload()`` during ``Runtime.__exit__``.  Between those calls, every
    tool returned by ``load()`` is available in the registry.
    """

    async def load(self) -> list[Tool]:
        """Initialise the provider and return its tool list."""
        ...

    async def unload(self) -> None:
        """Tear down the provider (close connections, subprocess, …)."""
        ...


# ---------------------------------------------------------------------------
# Config objects for well-known providers
# ---------------------------------------------------------------------------


@dataclass
class MCPServerConfig:
    """
    Connection config for an MCP tool server.

    Parameters
    ----------
    uri:
        ``mcp+stdio://path/to/server`` or ``mcp+http://host:port``.
    prefix:
        Namespace prepended to tool names (e.g. ``"db"`` → ``"db/query"``).
    filter:
        Predicate ``(tool_name: str) -> bool``; only passing tools are loaded.
    env:
        Extra environment variables forwarded to a stdio server process.
    """

    uri: str
    prefix: str | None = None
    filter: Callable[[str], bool] | None = None
    env: dict[str, str] = field(default_factory=dict)


@dataclass
class CLIToolConfig:
    """
    Config for a single CLI-backed tool.

    Parameters
    ----------
    command:
        Executable name (resolved via ``PATH``).
    description:
        Human-readable description.
    schema:
        JSON Schema for arguments.  When ``None``, a generic
        ``{"args": {"type": "array", "items": {"type": "string"}}}``
        schema is used.
    timeout:
        Per-call timeout in seconds.
    """

    command: str
    description: str = ""
    schema: dict[str, Any] | None = None
    timeout: float | None = 10.0


@dataclass
class HTTPToolConfig:
    """
    Config for an HTTP / OpenAPI tool source.

    Parameters
    ----------
    base_url:
        Root URL of the API.
    spec:
        Path to an OpenAPI spec file, or an already-parsed dict.
        When ``None``, each registered path becomes a single tool.
    headers:
        Static request headers (e.g. ``{"Authorization": "Bearer …"}``).
    auth:
        An ``httpx.Auth`` instance for bearer tokens, API keys, etc.
    prefix:
        Namespace prepended to tool names derived from operation IDs.
    """

    base_url: str
    spec: str | dict[str, Any] | None = None
    headers: dict[str, str] = field(default_factory=dict)
    auth: Any | None = None   # httpx.Auth; avoid hard import
    prefix: str | None = None


# ---------------------------------------------------------------------------
# ToolRegistry  – the main API
# ---------------------------------------------------------------------------


class ToolRegistry:
    """
    Ordered, namespaced collection of tools from heterogeneous providers.

    The registry is a *configuration* object: tools are not loaded until
    the owning ``Runtime`` starts.  This keeps the constructor cheap and
    allows the registry to be shared across test fixtures.

    Example::

        registry = (
            ToolRegistry()
            .register("add", lambda a, b: a + b, description="Add two numbers")
            .from_mcp("mcp+stdio://./tools/server.py", prefix="tools")
            .from_cli(["grep", "find"])
            .from_http("https://api.example.com", spec="openapi.yaml")
        )

    All ``.from_*`` methods return ``self`` for chaining.
    """

    def __init__(self, *, adapters: list[ToolAdapter] | None = None) -> None:
        self._entries: list[_RegistryEntry] = []
        self._extra_adapters: list[ToolAdapter] = list(adapters or [])
        # Populated by Runtime after load():
        self._loaded: dict[str, Tool] = {}

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(
        self,
        name: str,
        fn: Callable[..., Any],
        *,
        description: str = "",
        schema: dict[str, Any] | None = None,
        tags: dict[str, str] | None = None,
    ) -> "ToolRegistry":
        """
        Register a Python callable as a tool.

        Parameters
        ----------
        name:
            Unique tool name within this registry.
        fn:
            The callable to invoke.  May be sync or async; sync callables
            are wrapped in ``asyncio.to_thread`` automatically.
        description:
            Used by LLM tool-use prompts.  Defaults to ``fn.__doc__``.
        schema:
            JSON Schema for the parameters.  When ``None``, derived from
            the function signature using ``inspect``.
        tags:
            Arbitrary metadata for routing/filtering.
        """
        effective_desc = description or (fn.__doc__ or "").strip()
        effective_schema = schema or _schema_from_callable(fn)
        self._entries.append(
            _PythonEntry(
                name=name,
                fn=fn,
                description=effective_desc,
                schema=effective_schema,
                tags=tags or {},
            )
        )
        return self

    def from_mcp(
        self,
        server: str | MCPServerConfig,
        *,
        prefix: str | None = None,
        filter: Callable[[str], bool] | None = None,
        env: dict[str, str] | None = None,
    ) -> "ToolRegistry":
        """
        Load tools from an MCP server.

        Parameters
        ----------
        server:
            MCP server URI string or a full ``MCPServerConfig``.
            Supported URI schemes:
            - ``mcp+stdio://path/to/script.py``  – spawns a subprocess
            - ``mcp+http://host:port``            – connects over HTTP/SSE
        prefix:
            Namespace prefix added to every loaded tool name.
        filter:
            ``(tool_name) -> bool``; only tools for which this returns
            ``True`` are loaded.
        env:
            Extra environment variables for stdio servers.
        """
        if isinstance(server, str):
            server = MCPServerConfig(uri=server, prefix=prefix, filter=filter, env=env or {})
        self._entries.append(_MCPEntry(config=server))
        return self

    def from_cli(
        self,
        commands: list[str] | dict[str, CLIToolConfig],
    ) -> "ToolRegistry":
        """
        Expose CLI commands as tools.

        Parameters
        ----------
        commands:
            Either a list of executable names (described by their ``--help``
            text) or a dict mapping names to ``CLIToolConfig`` objects.

        Example::

            registry.from_cli(["grep", "ffmpeg"])
            registry.from_cli({"jq": CLIToolConfig("jq", description="JSON processor")})
        """
        if isinstance(commands, list):
            commands = {c: CLIToolConfig(command=c) for c in commands}
        for name, cfg in commands.items():
            self._entries.append(_CLIEntry(name=name, config=cfg))
        return self

    def from_http(
        self,
        base_url: str,
        *,
        spec: str | dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        auth: Any | None = None,
        prefix: str | None = None,
    ) -> "ToolRegistry":
        """
        Expose HTTP endpoints as tools, optionally driven by an OpenAPI spec.

        When ``spec`` is provided, each operation with an ``operationId``
        becomes a tool.  When ``spec`` is ``None``, each registered tool is
        a raw HTTP call with ``method``, ``path``, and ``body`` parameters.

        Parameters
        ----------
        base_url:
            Root URL, e.g. ``"https://api.openai.com/v1"``.
        spec:
            File path to an OpenAPI YAML/JSON spec, or an already-parsed dict.
        headers:
            Static headers forwarded with every request.
        auth:
            An ``httpx.Auth`` instance.
        prefix:
            Namespace prefix for tool names derived from ``operationId``.
        """
        cfg = HTTPToolConfig(
            base_url=base_url,
            spec=spec,
            headers=headers or {},
            auth=auth,
            prefix=prefix,
        )
        self._entries.append(_HTTPEntry(config=cfg))
        return self

    def extend(self, adapter: ToolAdapter) -> "ToolRegistry":
        """
        Attach a custom ``ToolAdapter`` for providers not covered by the
        built-in factory methods.
        """
        self._extra_adapters.append(adapter)
        return self

    # ------------------------------------------------------------------
    # Lookup  (available after Runtime loads the registry)
    # ------------------------------------------------------------------

    def get(self, name: str) -> Tool:
        """Return a loaded tool by name, or raise ``KeyError``."""
        try:
            return self._loaded[name]
        except KeyError:
            raise KeyError(f"Tool not found: {name!r}") from None

    def __contains__(self, name: str) -> bool:
        return name in self._loaded

    def __iter__(self) -> Iterator[Tool]:
        return iter(self._loaded.values())

    def __len__(self) -> int:
        return len(self._loaded)

    def __repr__(self) -> str:
        loaded = len(self._loaded)
        pending = len(self._entries) + len(self._extra_adapters)
        if loaded:
            return f"ToolRegistry(tools={loaded})"
        return f"ToolRegistry(pending_sources={pending})"


# ---------------------------------------------------------------------------
# Internal entry types  (hidden from public API)
# ---------------------------------------------------------------------------


@dataclass
class _PythonEntry:
    name: str
    fn: Callable[..., Any]
    description: str
    schema: dict[str, Any]
    tags: dict[str, str]


@dataclass
class _MCPEntry:
    config: MCPServerConfig


@dataclass
class _CLIEntry:
    name: str
    config: CLIToolConfig


@dataclass
class _HTTPEntry:
    config: HTTPToolConfig


_RegistryEntry = _PythonEntry | _MCPEntry | _CLIEntry | _HTTPEntry


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _schema_from_callable(fn: Callable[..., Any]) -> dict[str, Any]:
    """Derive a minimal JSON Schema from a function's signature."""
    sig = inspect.signature(fn)
    props: dict[str, Any] = {}
    required: list[str] = []
    type_map = {int: "integer", float: "number", str: "string", bool: "boolean"}

    for pname, param in sig.parameters.items():
        if pname in ("self", "cls"):
            continue
        annotation = param.annotation
        json_type = type_map.get(annotation, "string")
        props[pname] = {"type": json_type}
        if param.default is inspect.Parameter.empty:
            required.append(pname)

    schema: dict[str, Any] = {"type": "object", "properties": props}
    if required:
        schema["required"] = required
    return schema
