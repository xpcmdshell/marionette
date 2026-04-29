"""
Usage 1 – Quick local embedding.

The zero-config case.  Feels like sqlite3 or httpx:
no servers, no Docker, no setup.  Works in scripts,
notebooks, and pytest.
"""

import marionette

# ── 1a. Minimal: one-liner open/close ─────────────────────────────────────

with marionette.Session() as session:
    result = session.run("x = 40 + 2")
    result = session.run("x * 10")
    print(result.result)   # 420

    # Errors don't raise by default – inspect or re-raise
    bad = session.run("1 / 0")
    assert not bad.ok
    assert bad.error.exc_type == "ZeroDivisionError"

    # Raise explicitly when you want an exception
    # bad.raise_for_error()  →  ExecutionError: division by zero

    # State persists across cells
    session.run("import math")
    r = session.run("math.sqrt(144)")
    assert r.result == "12.0"   # result is repr() of the last expression


# ── 1b. With pre-installed packages ───────────────────────────────────────

with marionette.Session() as session:
    session.install("requests")
    r = session.run("""
import requests, json
resp = requests.get("https://httpbin.org/get", timeout=5)
json.loads(resp.text)["url"]
""")
    print(r.result)   # 'https://httpbin.org/get'


# ── 1c. Seeding the namespace from the host ───────────────────────────────

config = {"api_key": "test-key", "env": "staging"}

with marionette.Session(variables={"config": config}) as session:
    r = session.run("config['env'].upper()")
    assert r.result == "'STAGING'"


# ── 1d. Checkpoint / restore ──────────────────────────────────────────────

with marionette.Session() as session:
    session.run("results = []")
    session.run("results.append(1)")
    snap = session.checkpoint()          # save state after first append

    session.run("results.append(2)")
    session.run("results.append(3)")
    r = session.run("results")
    assert r.result == "[1, 2, 3]"

    session.restore(snap)               # rewind
    r = session.run("results")
    assert r.result == "[1]"            # back to one item


# ── 1e. Artifacts ─────────────────────────────────────────────────────────

with marionette.Session() as session:
    session.install("matplotlib")
    r = session.run("""
import matplotlib.pyplot as plt
plt.figure()
plt.plot([1, 2, 3], [1, 4, 9])
plt.savefig("parabola.png")
""")
    if r.artifacts:
        chart = r.artifacts[0]
        print(f"Got artifact: {chart.name} ({chart.mime_type}, {chart.size} bytes)")
        # chart.save("./parabola.png")      # write to disk
        # chart.read()                      # get raw bytes
