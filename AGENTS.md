# Working on Marionette

Marionette exposes host tools, storage, and workflows to persistent Python sessions through interchangeable executors. Read `README.md` for the public API and `docs/` for deeper design and usage details.

## Setup

Use Python 3.13 or newer and `uv`. If you use [`mise`](https://mise.jdx.dev/), `mise.toml` pins Python 3.13, Deno 2.9.6, `ripgrep`, and `uv`, and provides `mise run setup`, `mise run check`, and `mise run test`.

Directly from the repository root:

```sh
uv sync --locked --extra testing --extra redis --extra modal --extra sprites --extra copilot --extra microsandbox --extra langchain --extra pydantic-ai --extra openai-agents
uv run --no-sync prek install -f --prepare-hooks
```

Install the supplied Git hooks via `prek` as part of development setup. They catch forgotten lint, formatting, type, and TypeScript issues before a commit, avoiding the push → CI failure → fix → push loop. Git does not install hooks automatically when cloning.

Linked worktrees share the installed hook, but each needs its own `uv sync` setup. To locate the hook, use `git rev-parse --git-path hooks/pre-commit` rather than assuming `.git` is a directory. If the hook is missing or its original checkout's environment has been removed, rerun the installation command from a configured checkout.

Installing optional SDKs does not require credentials or authorize live service calls.

`SpritePython` requires the `sprites` extra and authenticates with `SPRITE_TOKEN`. A Sprite CLI
login does not populate that environment variable or otherwise configure the SDK. Live Sprite tests
remain explicitly opt-in.

The regular integration suite also needs Deno and `ripgrep` (`rg`) on `PATH`. Docker tests need a running Docker daemon. CI pins its tool versions in `.github/workflows/ci.yml`.

## Repository map

- `src/marionette/runtime.py`, `session.py`, and `tool_config.py`: host runtime, session lifecycle, tool source configuration, and execution orchestration.
- `src/marionette/guest.py`: shared Python-side guest bridge.
- `src/marionette/executors/`: local Python, Deno/Pyodide, Microsandbox, Modal, Sprite, and remote execution backends, plus `tool_host.py`, `host_assets.py`, and `host_bootstrap.py`.
- `src/marionette/tools/`, `services.py`, `workflows.py`, `artifacts.py`, and storage modules: host capabilities and persistence.
- `src/marionette/cli/`: command-line entry points.
- `tests/`: unit and integration tests, including Docker and explicitly enabled live-service coverage.
- `examples/`: runnable integrations and agent examples.
- `docs/`: detailed documentation.

## Architectural invariants

Preserve these boundaries across changes. Altering any of them requires explicit design discussion with the maintainer rather than a local workaround:

- **Script sandbox vs. native tool host vs. durable Runtime storage:** On `MicrosandboxPython`, `ModalPython`, and `SpritePython`, agent scripts run inside Deno/Pyodide (`Sandbox.locked()` by default), explicit tools run natively inside that VM/container via `tool_host.py`, and durable state (`artifacts`, `workflows`, `deps`) stays on the host `Runtime`. Never route backend tool calls back to the initiating application host or fall back to caller-local tools when backend configuration fails.
- **Explicit `ToolConfig` and session-scoped tools:** Configure tools once on `Runtime(tools=ToolConfig.local(...)|.directory(...)|.factory(...))`, and discover/invoke them through `session.tools` (never `runtime.tools`). Each `Executor` declares `tool_host` (`"application"`, `"executor"`, or `"remote"`), and `Runtime.session()` rejects mismatched configs synchronously before provisioning. Local tool registries initialize lazily on first local session startup and close with the `Runtime`.
- **Fail closed, no silent fallbacks or default executors:** Do not default to an executor, weaken auth, swallow disposal/cleanup failures, or silently reset a timed-out or cancelled session. Timeouts and cancellations retire the session and destroy owned compute (VMs, Modal sandboxes, Sprites); callers open a replacement session. Do not add legacy compatibility shims unless explicitly requested.
- **Opaque MessagePack wire envelope:** Internal worker messages carry `type`, `id`, and binary `payload`. Executor transports, relays, and Deno route only `type`/`id` and never decode Python payloads or unpickle guest data on the host.
- **Explicit resource ownership:** Marionette closes only resources it creates (owned venvs, owned SDK clients, owned sandboxes/Sprites/VMs, internal stores) and never mutates or closes caller-supplied interpreters, clients, or storage backends. Never bake runtime `env` secrets into Modal image layers or Sprite exec URLs, and unlink file-backed bootstrap/tool-host JSON configs before starting guest scripts.
- **Locking discipline:** Hold `Runtime._lock` only for short state transitions (session registration and shutdown snapshotting), never across slow executor startup or `deps.sync()`. Serialize lazy local tool discovery on `Runtime._tools_lock` and duplicate starts on `Session._start_lock`.

## Debugging and diagnostics

- **Library logging is silent by default:** `marionette` attaches a `logging.NullHandler()` at package import and never prints unsolicited logs. Configure the `marionette` logger (for example `logging.getLogger("marionette").setLevel(logging.DEBUG)` with a handler, or pytest `caplog` on `marionette.satellite`) to capture server/worker failure records such as `/worker` startup exceptions.
- **Inspecting execution failures:** `RunError` retains the full `RunResult` (`exc.result.stdout`, `exc.result.stderr`, `exc.result.events`, `exc.traceback`). Prefer inspecting `result.events` and `result.error` rather than re-running code blindly.
- **Worker output isolation:** Native workers (`local_worker.py`, `tool_host.py`) run under `native_stdio.py`, which keeps arbitrary stdout/stderr bytes off the framed MessagePack control stream. When diagnosing a crashed native or WebSocket worker, check the supervisor/container stderr tail (Modal attaches entrypoint stderr diagnostics to transport failures; `websocket_worker.py` drains worker stderr into diagnostics).
- **Pyodide cache isolation:** `tests/conftest.py` shares a session-scoped `deno_cache_dir` inside pytest's temporary directory across ordinary Pyodide tests; cache-security tests use dedicated `tmp_path` caches. Set `MARIONETTE_DENO` to point local Pyodide tests at a specific Deno binary.

## Code conventions

- **Use practical type hints.** Annotate parameters, return values, and variables where types are known or can be expressed simply. Aim for complete, useful annotations on external developer- and consumer-facing APIs. Avoid redundant local annotations when inference is clear. Type hints describe contracts; they do not enforce values at runtime. Do not introduce casts, suppression comments, unnecessary coercions, or elaborate abstractions just to satisfy a checker or annotate everything. Keep annotation work scoped to the change.
- **Test real use cases and behavior.** Prioritize core features and end-to-end workflows across meaningful combinations of frontends, backends, and configurations, rather than aiming for one unit test per function. Each test should fail on a plausible bug in observable behavior. Avoid tautologies, member-existence checks, and assertions about source spelling or internal wiring. Focused unit tests are useful for genuine edge cases and failure paths. Exercise real functionality and services when practical instead of mocking them away. Use mocks only where a real dependency or failure condition is impractical to exercise, and do not treat mocked coverage as proof of the real integration. Live paid or authenticated tests still require explicit permission.
- **Follow existing codebase conventions.** Reuse established interfaces, naming, structure, and code style rather than introducing a competing pattern. Let Ruff handle formatting. Keep guest execution responsibilities separate from host capability policy, and update affected callers and documentation when changing a public contract.

## Documentation audience

`README.md` and `docs/` are user-facing. Include information that helps users configure, use,
integrate, or troubleshoot Marionette, including observable API behavior and limitations they
can act on. Do not add internal implementation explanations, debugging narratives, or records
of completed work merely because code changed. Ask what a user can do with the information.
Keep maintainer-facing design reasoning beside the relevant code, and contributor instructions
in this file. An internal-only change usually needs no user-documentation update.

## Commit checks

The installed Git hook (managed by `prek` using `.pre-commit-config.yaml`) runs Ruff lint, Ruff formatting, `ty` type checking on `src/marionette`, and `deno check` on `src/marionette/executors/deno_runner/*.ts` automatically on every commit. All checks are **check-only**: they reject errors rather than rewriting files. `prek` temporarily stashes unstaged tracked changes so those changes cannot hide errors in the staged snapshot.

Ruff, `ty`, and `prek` are pinned in `pyproject.toml` and `uv.lock`. Ruff configuration also lives in `pyproject.toml`: Python error, bugbear (`B`), pyupgrade (`UP`), antipattern/hygiene rules (`PGH003`, `PGH004`, `TRY203`, `RUF009`, `RUF012`, `RUF022`, `RUF059`, `SIM105`), import ordering (`I`), and formatting at 100 columns. Only Python files are checked by Ruff; Markdown code examples are not reformatted.

If you edited Python or TypeScript code, run the following before committing (or `mise run check`), then review and stage the intended changes. The hook is a backstop for forgotten checks, not a replacement for this step:

```sh
uv run --no-sync ruff check --fix .
uv run --no-sync ruff format .
uv run --no-sync prek run --all-files
```

Some lint errors require manual fixes. If a check or commit fails, fix the reported errors, rerun the commands above, and stage the repairs before retrying the commit. Do not bypass the hook with `--no-verify` or `SKIP`, add blanket ignores, or use unsafe fixes to get a commit through. If the environment is missing or the pinned tool version changes, rerun setup.

CI runs the same `prek` configuration in its `Quality` job. The test, container, and packaging jobs wait for that job to pass, avoiding expensive work on a change that fails basic checks.

## Choosing verification

Start with tests covering the changed behavior:

```sh
uv run --no-sync pytest tests/test_runtime_convenience_constructors.py
```

Use the actual relevant test path; inspect `tests/` rather than assuming every module has a matching test file. Run the broader regular suite when changes cross backend or runtime boundaries:

```sh
MARIONETTE_RUN_MODAL_E2E=0 MARIONETTE_RUN_SPRITE_E2E=0 MARIONETTE_RUN_MICROSANDBOX_E2E=0 MARIONETTE_RUN_NETWORK_E2E=1 uv run --no-sync pytest -m "not docker"
```

Network-enabled tests may download packages and public resources. They are not permission to make paid or authenticated service calls. Do not enable live Modal, Sprite, or LLM tests unless explicitly requested. Sprite coverage is opt-in with `MARIONETTE_RUN_SPRITE_E2E=1`; setting the flag and making the live call still require explicit permission because the test creates billable account resources.

Microsandbox coverage is local-only and opt-in with `MARIONETTE_RUN_MICROSANDBOX_E2E=1`.
It requires the `microsandbox` extra, Deno 2.9.6, and a supported local hypervisor, and may download
OCI images and packages. Use a dedicated, short `MSB_HOME` to isolate test state and avoid Unix
socket path limits on macOS. Set SDK environment variables before starting Python:

```sh
MSB_HOME="$(mktemp -d /tmp/mrn-msb.XXXXXX)" MSB_BACKEND=local \
  MARIONETTE_RUN_MICROSANDBOX_E2E=1 uv run --no-sync pytest \
  tests/test_microsandbox_executor.py tests/test_microsandbox_cli.py
```

The shared interpreter fixture covers native Python and local Pyodide. Microsandbox's dedicated
journeys exercise VM-local tools, script permissions, durable storage, and frontend/session isolation.
`tests/test_tool_host.py` exercises the real native tool endpoint without requiring a hypervisor.
Remove the dedicated runtime directory only after its VMs have been reclaimed.

For container-related changes, with Docker running:

```sh
docker pull redis:7-alpine
uv run --no-sync pytest -m docker
```

Check for unexpected skips as well as failures. Documentation-only changes do not need behavioral test suites. Formatting-only changes need the quality checks, not a repeat of every integration test.

## Git workflow

`main` is protected. Work on a feature branch and use a pull request; required checks must pass before merging. Keep an in-progress change coherent by amending its commit when appropriate rather than stacking correction commits. Never rewrite `main` or overwrite someone else's work.
