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
