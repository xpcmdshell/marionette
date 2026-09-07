// Bootstrap is data-only. Never import or execute code from a cache that an
// earlier guest might have modified. This asset belongs to Pyodide 0.29.3.
const filename = "msgpack-1.1.2-cp313-cp313-pyodide_2025_0_wasm32.whl";
const expectedDigest =
  "802f05c8e529672806576596d6c37f49a58656d316c32ca1c1f96f6bb70b00a3";
const [bootstrapCache, sessionCache] = Deno.args;
if (!bootstrapCache || !sessionCache) {
  throw new Error("Missing package cache paths");
}

const cached = `${bootstrapCache}/${filename}`;
let wheel: Uint8Array<ArrayBuffer>;
let downloaded = false;
try {
  if ((await Deno.lstat(cached)).isSymlink) {
    throw new Error("Bootstrap wheel must not be a symlink");
  }
  wheel = await Deno.readFile(cached);
} catch (error) {
  if (!(error instanceof Deno.errors.NotFound)) throw error;
  const response = await fetch(
    `https://cdn.jsdelivr.net/pyodide/v0.29.3/full/${filename}`,
  );
  if (!response.ok) {
    throw new Error(`Cannot download worker codec: HTTP ${response.status}`);
  }
  wheel = new Uint8Array(await response.arrayBuffer());
  downloaded = true;
}

const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", wheel));
const actualDigest = Array.from(
  digest,
  (byte) => byte.toString(16).padStart(2, "0"),
).join("");
if (actualDigest !== expectedDigest) {
  throw new Error("Worker codec integrity check failed");
}

if (downloaded) {
  // Concurrent session starts must never observe a partially written wheel.
  const temporary = await Deno.makeTempFile({ dir: bootstrapCache });
  try {
    await Deno.writeFile(temporary, wheel);
    await Deno.rename(temporary, cached);
  } finally {
    try {
      await Deno.remove(temporary);
    } catch (error) {
      if (!(error instanceof Deno.errors.NotFound)) throw error;
    }
  }
}
await Deno.writeFile(`${sessionCache}/${filename}`, wheel);
