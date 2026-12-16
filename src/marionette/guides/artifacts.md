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
