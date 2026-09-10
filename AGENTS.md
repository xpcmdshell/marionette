# Working on Marionette

Marionette exposes host tools, storage, and workflows to persistent Python sessions through interchangeable executors. Read `README.md` for the public API and `docs/` for deeper design and usage details.

## Setup

Use Python 3.13 or newer and `uv`. From the repository root:

```sh
uv sync --locked --extra testing --extra redis --extra modal --extra sprites --extra copilot --extra microsandbox
uv run --no-sync pre-commit install --install-hooks
```

Install the supplied pre-commit checks as part of development setup. They catch forgotten lint and formatting fixes before a commit, avoiding the push → CI failure → fix → push loop. Git does not install hooks automatically when cloning.

Linked worktrees share the installed hook, but each needs its own `uv sync` setup. To locate the hook, use `git rev-parse --git-path hooks/pre-commit` rather than assuming `.git` is a directory. If the hook is missing or its original checkout's environment has been removed, rerun the installation command from a configured checkout.

Installing optional SDKs does not require credentials or authorize live service calls.

`SpritePython` requires the `sprites` extra and authenticates with `SPRITE_TOKEN`. A Sprite CLI
login does not populate that environment variable or otherwise configure the SDK. Live Sprite tests
remain explicitly opt-in.

The regular integration suite also needs Deno and `ripgrep` (`rg`) on `PATH`. Docker tests need a running Docker daemon. CI pins its tool versions in `.github/workflows/ci.yml`.

## Repository map

- `src/marionette/runtime.py` and `session.py`: host runtime, session lifecycle, and execution orchestration.
- `src/marionette/guest.py`: shared Python-side guest bridge.
- `src/marionette/executors/`: local Python, Deno/Pyodide, Modal, Sprite, and remote execution backends.
- `src/marionette/tools.py`, `services.py`, `workflows.py`, `artifacts.py`, and storage modules: host capabilities and persistence.
- `src/marionette/cli/`: command-line entry points.
- `tests/`: unit and integration tests, including Docker and explicitly enabled live-service coverage.
- `examples/`: runnable integrations and agent examples.
- `docs/`: detailed documentation.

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

The installed Git pre-commit hook runs Ruff lint and formatting checks automatically on every commit. Both checks are **check-only**: they reject errors rather than rewriting files. Pre-commit temporarily stashes unstaged tracked changes so those changes cannot hide errors in the staged snapshot.

Ruff and pre-commit are pinned in `pyproject.toml` and `uv.lock`. Ruff configuration also lives in `pyproject.toml`: basic Python error checks, import ordering, and formatting at 100 columns. Only Python files are included; Markdown code examples are not reformatted.

If you edited Python code, run the following before committing, then review and stage the intended changes. The hook is a backstop for forgotten checks, not a replacement for this step:

```sh
uv run --no-sync ruff check --fix .
uv run --no-sync ruff format .
uv run --no-sync pre-commit run --all-files
```

Some lint errors require manual fixes. If a check or commit fails, fix the reported errors, rerun the commands above, and stage the repairs before retrying the commit. Do not bypass the hook with `--no-verify` or `SKIP`, add blanket ignores, or use unsafe fixes to get a commit through. If the environment is missing or the pinned tool version changes, rerun setup.

CI runs the same pre-commit configuration in its `Quality` job. The test, container, and packaging jobs wait for that job to pass, avoiding expensive work on a change that fails basic checks.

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
