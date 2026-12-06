# Marionette: getting started

Marionette runs Python in a persistent interpreter. Send Python source to `run_code`. Variables, imports, and functions survive between calls in the same session. Top-level `await` is supported.

```python
values = [10, 20, 30]
sum(values)
```

The final expression becomes the result’s `value`; `print()` output appears separately in `stdout`. Return a useful summary rather than dumping large datasets.

Four namespaces are already available—no imports required:

| Namespace | Purpose |
|---|---|
| `tools` | Discover and call host-provided capabilities. |
| `artifacts` | Save and retrieve data or files beyond the current session. |
| `workflows` | Compose tools and Python into reusable, parameterized operations. |
| `deps` | Inspect and manage configured Python dependencies. |

## Call host tools

Discover relevant capabilities before calling them:

```python
await tools.search("release")
```

Use `await tools.list()` to list namespaces and callables. Discovery describes the available tools and their inputs. These are **host tools callable from Python**, not Marionette’s MCP endpoints. An empty list means no host tools are configured.

Call a discovered tool by its name and arguments:

```python
# If discovery exposes releases.list with a project parameter:
releases = await tools.call("releases.list", {"project": "example"})
```

Generated bindings also support calls such as `await tools.releases.list(project="example")`. Availability and names depend on the host configuration.

Tools belong to the current session's execution host. With Microsandbox, Modal, or Sprite,
native tools run inside that job's VM/container and can have broader permissions than Python scripts.
A denied direct file, network, or subprocess operation does not imply that an explicitly exposed tool is unavailable.
Use discovered tools rather than assuming access to the application machine.

## Save and retrieve artifacts

Save data you need beyond interpreter memory:

```python
await artifacts.save("summary.json", {"total": sum(values)})
summary = await artifacts.load("summary.json")
summary
```

Save a guest-local file with `await artifacts.save_file("report.csv")`.

- `await artifacts.search(pattern="**/*summary*")` finds artifacts by name using Python glob patterns.
- `await artifacts.get("summary.json")` returns metadata.
- `await artifacts.load("summary.json")` returns the stored data.

Search uses case-sensitive Python `glob` patterns with `/` as the path separator. `*` matches within one segment; `**` includes nested paths. For example, `await artifacts.search(pattern="reports/**/*.pdf")` finds PDFs directly under `reports/` and in its nested paths. Hidden names are included. Results are metadata records sorted by name, not file contents.

Saved artifacts belong to the configured workspace. Session variables are not saved automatically.

## Build reusable workflows

Once you have a useful process working, save it as a workflow so you can repeat it with new inputs without reconstructing the steps. Workflows can combine host tools, Python processing, artifact creation, and other workflows into one named operation.

Discover existing workflows before building a new one:

```python
await workflows.search("release summary")
```

Inspect a match with `await workflows.get(name)`, then run it with `await workflows.invoke(name, ...)`.

To create a workflow, provide Python source defining `run`. Its parameters become the workflow’s inputs. Use an async function when calling the provided namespaces:

```python
await workflows.create(
    name="summarize",
    source="""async def run(values: list[float]):
    result = {"count": len(values), "total": sum(values)}
    await artifacts.save("summary.json", result)
    return result
""",
)
await workflows.invoke("summarize", values=[10, 20, 30])
```

Workflow source has access to `tools`, `artifacts`, `workflows`, and `deps`, but **does not capture your session variables or imports**. Pass inputs explicitly and include imports in the source.

## Use Python packages

Import available packages normally. Inspect dependency configuration and status with:

```python
await deps.list()
await deps.status()
```

Where the host permits installation:

```python
await deps.add("httpx")
import httpx
```

Package availability, installation, filesystem access, and network access depend on the
configured executor and host policy. Runtime dependency changes are disabled by default;
package installation can execute third-party code, and `LocalPython` is native Python,
not a sandbox. A remote host controls whether dependency changes are permitted.

## Handle failures

- Check the execution result’s `status` and `error`. Ordinary Python exceptions do not reset the interpreter; earlier mutations or side effects may already have happened.
- Host-enforced timeouts retire the session. Do not assume its variables survive or that
  retrying restores them. MCP clients can call `reset_session` after a timeout, or for a
  deliberate reset, to close the old session and start a fresh interpreter; variables
  and imports are lost, while persisted artifacts and workflows remain. For Microsandbox, Modal,
  and Sprite, reset also replaces the VM/container, native tool processes, and guest disk.
- Await asynchronous work before finishing a call. Do not rely on background tasks continuing between executions.
- Tool calls and artifact writes are not rolled back when later code fails. Check existing state before retrying operations with side effects.
