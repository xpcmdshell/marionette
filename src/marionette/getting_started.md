# Marionette: getting started

Marionette runs Python in a persistent interpreter. Send Python source to `${tool_name}`. Variables, imports, and functions survive between calls in the same session. Top-level `await` is supported.

```python
values = [10, 20, 30]
sum(values)
```

The final expression becomes the result’s `value`; `print()` output appears separately in `stdout`. Return a useful summary rather than dumping large datasets.

The following namespaces are available without imports: ${namespaces}.

## Call host tools

Discover relevant capabilities before calling them:

```python
await tools.search("release")
```

Use `await tools.list()` to list namespaces and callables. Discovery describes the available tools and their inputs. These are **host tools callable from Python** inside the interpreter. An empty list means no host tools are configured.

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

${namespace_guides}## Handle failures

- Check the execution result’s `status` and `error`. Ordinary Python exceptions do not reset the interpreter; earlier mutations or side effects may already have happened.
- Host-enforced timeouts retire the session. Do not assume its variables survive or that
  retrying restores them. ${reset_guidance}
- Await asynchronous work before finishing a call. Do not rely on background tasks continuing between executions.
- Side effects are not rolled back when later code fails. Check existing state before retrying operations with side effects.
