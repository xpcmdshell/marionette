"""
marionette design notes
=======================

§1  Signatures at a glance
--------------------------

    # Zero-config
    marionette.Session(**runtime_kwargs, **session_kwargs) -> Session

    # Production
    marionette.Runtime(
        executor:    Executor        = LocalSubprocessExecutor(),
        sandbox:     Sandbox         = Sandbox.permissive(),
        tools:       ToolRegistry    = ToolRegistry(),
        middleware:  MiddlewareChain = MiddlewareChain(),
        artifacts:   ArtifactStore   = MemoryArtifactStore(),
        deps:        DependencyManager = PipDependencyManager(),
        session_ttl: float | None    = None,
        max_sessions: int | None     = None,
    ) -> Runtime

    runtime.session(
        id:         str | None           = None,
        metadata:   dict                 = {},
        sandbox:    Sandbox | None       = None,   # override
        variables:  dict | None          = None,
        timeout:    float | None         = None,
        middleware: MiddlewareChain|None  = None,   # appended to runtime chain
    ) -> Session

    session.run(code, *, timeout=None, artifacts=True) -> ExecutionResult
    session.run_async(...)                             -> ExecutionResult  (awaitable)

    session.call_tool(name, /, **kwargs)               -> ToolResult
    session.call_tool_async(...)                       -> ToolResult  (awaitable)

    session.install(*packages, upgrade=False)          -> None
    session.reset()                                    -> None
    session.checkpoint()                               -> SessionCheckpoint
    session.restore(checkpoint)                        -> None

    session.variables  -> dict[str, Any]   (copy)
    session.history    -> list[ExecutionRecord]
    session.tool_history -> list[ToolRecord]

    # Result accessors
    result.stdout / .stderr / .result / .artifacts / .error / .duration
    result.ok                          -> bool
    result.raise_for_error()           -> ExecutionResult  (or raises ExecutionError)
    artifact.read() / .read_text() / .save(path)

    # Sandbox
    Sandbox(files, network, imports, commands, memory_mb, cpu_percent, timeout)
    Sandbox.permissive() / .default() / .locked()

    # Middleware chain (fluent)
    MiddlewareChain()
        .deny(when=fn, message, rule)
        .log(level, sink)
        .approve(handler, timeout)
        .rewrite(transform=fn)
        .inject(before=code, after=code, variables={})
        .cache(store, ttl, key)
        .retry(max_attempts, backoff, on)

    # Tool registry (fluent)
    ToolRegistry()
        .register(name, fn, *, description, schema, tags)
        .from_mcp(server_uri_or_config, *, prefix, filter, env)
        .from_cli(commands)
        .from_http(base_url, *, spec, headers, auth, prefix)
        .extend(custom_adapter)

    # Pluggable protocols
    Executor          – start / execute / reset / stop
    ArtifactStore     – put / fetch / delete / exists
    DependencyManager – create_venv / install_packages / list_packages
    ToolAdapter       – load / unload
    CacheStore        – get / set


§2  What the internals hide
----------------------------

Kernel / IPC
    The LocalSubprocessExecutor spawns a minimal "kernel" process per
    session.  The kernel evaluates cells using exec(compile(...)), captures
    stdout/stderr via sys.stdout replacement, serialises the last expression
    via repr(), and ships results back over a Unix domain socket.  None of
    this is visible to callers; they only ever see ExecutionResult.

    The kernel also intercepts file-system writes (via a patched open() in
    a restricted scope) to build the artifact_paths list, which the runtime
    then ingests into the ArtifactStore.

Venv lifecycle
    Each session has its own virtual environment created in a temp directory
    by the DependencyManager.  The executor's child process runs with that
    venv's interpreter.  The venv is cleaned up when the session closes.
    Callers see only session.install() / ExecutionResult.ok.

Middleware execution
    The MiddlewareChain stages are materialised into an actual Python call
    chain inside _runtime.py only when a session is started.  The chain
    is compiled once per session, not per call.  Cache and retry are
    implemented as coroutine wrappers around the raw executor call.

Tool loading
    ToolRegistry._entries holds lazy descriptors.  When Runtime.start()
    is called, each _MCPEntry spawns (or connects to) its MCP server and
    issues the tools/list RPC.  _HTTPEntry loads and parses the OpenAPI
    spec.  All results are normalised into Tool objects keyed in
    _loaded.  Callers only ever touch get() / __iter__.

Result serialisation
    ExecutionResult.result is always a str (the repr() of the final
    expression).  This is a deliberate constraint: it avoids the complexity
    of cross-process object sharing and keeps results serialisable to JSON
    without any special handling.  Callers that need structured data should
    assign to a variable and inspect session.variables, or use artifacts.

Async bridging
    _run_sync detects a running event loop (Jupyter, FastAPI) and schedules
    the coroutine on it via loop.create_task(), then blocks on a
    concurrent.futures.Future.  In plain scripts, asyncio.run() is used.
    This means callers can use the sync API everywhere without thinking
    about the event loop.

Container management (DockerExecutor)
    The executor holds a docker.DockerClient in a class-level connection
    pool.  Container labels (marionette.session_id=…) are used to GC
    orphaned containers at startup.  Port bindings and volume mounts are
    computed from the Sandbox before container creation.  All of this is
    hidden behind the Executor protocol.


§3  Tradeoffs
-------------

T1  result.result is always str (repr)
    Pro:  Zero serialisation complexity; works across process boundaries;
          JSON-serialisable; no object-graph leakage between host and sandbox.
    Con:  Callers cannot use the returned value directly as a Python object.
    Mitigation: Variables are accessible via session.variables for cases
    where structured data is needed.  Artifacts handle binary outputs.
    Alternative rejected: pickle across the socket boundary – introduces
    deserialization attack surface and breaks with complex types (locks,
    file handles, C extensions).

T2  Sync-first API with opt-in async
    Pro:  Feels like sqlite3/httpx; no async/await boilerplate in the common
          case; pytest fixtures work naturally (no pytest-asyncio required for
          the basic fixture).
    Con:  _run_sync has a race condition when called from a running event loop
          (the concurrent.futures.Future approach can deadlock if the loop
          thread is blocked).
    Mitigation: Document that callers inside an async context should use
    run_async; provide an asynccontextmanager variant of Runtime.session().
    Alternative rejected: async-only API (rejected because it makes the
    sqlite3-level quickstart require boilerplate).

T3  One venv per session
    Pro:  Full isolation between sessions; no dependency version conflicts;
          mirrors the mental model of "one notebook = one environment".
    Con:  Cold-start cost (~200 ms for uv, ~2 s for pip on first create);
          disk usage for long-running apps with many short sessions.
    Mitigation: UvDependencyManager reduces this to ~50 ms;
    PipDependencyManager.pre_install avoids per-session installs for
    common packages; session_ttl + warm pool amortises the cost.
    Alternative: shared venv per runtime (rejected – breaks isolation
    guarantees and causes hard-to-debug version conflicts in multi-tenant
    scenarios).

T4  Middleware is runtime-scoped, not session-scoped (primarily)
    Pro:  Security policy is centralised and cannot be circumvented by
          callers that create their own sessions.  Operators set it once.
    Con:  Per-session customisation requires the runtime.session(middleware=…)
          parameter, which appends to – not replaces – the runtime chain.
    Mitigation: The append semantics are intentional: a caller can add
    extra stages but cannot remove the runtime's deny rules.

T5  Fluent builders (MiddlewareChain, ToolRegistry) are mutable until attached
    Pro:  Easy to compose incrementally (chain.log().deny().cache()).
          Low syntactic overhead.
    Con:  Mutating a shared chain after it is attached to a Runtime produces
          surprising behaviour.
    Mitigation: Runtime.start() calls chain.copy() internally; later mutations
    to the original chain do not affect running sessions.  Document this.

T6  Protocols over ABCs for Executor / ArtifactStore / DependencyManager
    Pro:  Structural subtyping – any class with the right methods works;
          no import of the library needed for simple test doubles.
    Con:  Protocol checking at runtime requires @runtime_checkable, which
          only checks method existence, not signatures.
    Mitigation: All protocols are @runtime_checkable and include full type
    annotations so type-checkers (mypy, pyright) catch signature mismatches.

T7  Checkpoint uses pickle
    Pro:  Works with arbitrary Python objects in the namespace; zero extra
          dependencies; mirrors what IPython/Jupyter kernels do.
    Con:  Pickle is a deserialization attack surface; checkpoints are not
          portable across Python versions or platforms.
    Mitigation: Checkpoints are held in memory only (they are never written
    to disk by default).  S3ArtifactStore does not store checkpoints.
    Callers who need durable checkpoints are responsible for securing the
    bytes.  Alternative: cloudpickle for cross-version support.

T8  Tool names are flat strings (with optional "/" prefix convention)
    Pro:  Simple; works for LLM tool-use prompts which expect flat name lists.
    Con:  No namespace enforcement; two adapters can produce the same name.
    Mitigation: from_mcp(prefix=…) and from_http(prefix=…) are the standard
    namespacing mechanism.  Conflicts at load time raise ValueError.
    Alternative: hierarchical dict rejected – adds complexity with no
    benefit for the LLM tool-use case.
"""
