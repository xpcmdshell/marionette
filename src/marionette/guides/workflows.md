## Build reusable workflows

Once you have a useful process working, save it as a workflow so you can repeat it with new inputs without reconstructing the steps. Workflows can combine host tools, Python processing, and other workflows into one named operation.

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
    return result
""",
)
await workflows.invoke("summarize", values=[10, 20, 30])
```

Repeating `workflows.create` with the current definition keeps its version. Changing the source, description, or tags publishes a new version. For partial edits, use `await workflows.update(name, source=..., expected_version=...)`.

Workflow source has access to the same namespaces as your session, but **does not capture your session variables or imports**. Pass inputs explicitly and include imports in the source.
