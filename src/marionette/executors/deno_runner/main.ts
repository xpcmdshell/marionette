type RequestMessage =
  | { id: string; type: "init"; manifest: ToolManifest }
  | { id: string; type: "exec"; code: string }
  | { id: string; type: "host.result"; ok: boolean; value?: unknown; error?: { message?: string } }
  | { id: string; type: "close" };

type ToolManifest = {
  tools: Array<{ name: string; parameters: string[]; required: string[] }>;
};

type ResponseMessage =
  | { id: string; type: "ready" }
  | { id: string; type: "exec.result"; stdout: string; stderr: string; value: unknown; error: string | null }
  | { id: string; type: "host.call"; target: string; method: string; kwargs: Record<string, unknown> }
  | { id: string; type: "error"; message: string };

const encoder = new TextEncoder();
let worker: Worker | null = null;
let nextId = 0;
const pending = new Map<string, { resolve: (value: any) => void; reject: (reason: Error) => void }>();

function write(message: ResponseMessage) {
  Deno.stdout.writeSync(encoder.encode(JSON.stringify(message) + "\n"));
}

async function* lines() {
  const decoder = new TextDecoder();
  let buffer = "";
  for await (const chunk of Deno.stdin.readable) {
    buffer += decoder.decode(chunk, { stream: true });
    while (buffer.includes("\n")) {
      const index = buffer.indexOf("\n");
      yield buffer.slice(0, index);
      buffer = buffer.slice(index + 1);
    }
  }
}

function startWorker() {
  worker?.terminate();
  worker = new Worker(new URL("./worker.ts", import.meta.url), { type: "module" });
  worker.onmessage = (event: MessageEvent) => {
    const message = event.data;
    if (message?.type === "rpc.request") {
      write({
        id: String(message.id),
        type: "host.call",
        target: String(message.target),
        method: String(message.method),
        kwargs: (message.kwargs ?? {}) as Record<string, unknown>,
      });
      return;
    }
    const entry = pending.get(String(message?.id));
    if (!entry) return;
    pending.delete(String(message.id));
    if (message.type === "error") entry.reject(new Error(String(message.message ?? "worker error")));
    else entry.resolve(message);
  };
}

async function workerRequest(message: Record<string, unknown>) {
  if (!worker) startWorker();
  const id = String(message.id ?? `runner-${++nextId}`);
  return await new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    worker!.postMessage({ id, ...message });
  });
}

for await (const line of lines()) {
  if (!line.trim()) continue;
  let request: RequestMessage;
  try {
    request = JSON.parse(line);
  } catch (error) {
    write({ id: "parse", type: "error", message: String(error) });
    continue;
  }
  try {
    if (request.type === "init") {
      startWorker();
      await workerRequest({ type: "boot", manifest: request.manifest });
      write({ id: request.id, type: "ready" });
      continue;
    }
    if (request.type === "exec") {
      workerRequest({ id: request.id, type: "exec", code: request.code })
        .then((result) => {
          write({
            id: request.id,
            type: "exec.result",
            stdout: String(result.stdout ?? ""),
            stderr: String(result.stderr ?? ""),
            value: result.value ?? null,
            error: result.error ?? null,
          });
        })
        .catch((error) => {
          write({ id: request.id, type: "error", message: String((error as Error)?.stack ?? error) });
        });
      continue;
    }
    if (request.type === "host.result") {
      worker?.postMessage(request);
      continue;
    }
    if (request.type === "close") {
      worker?.terminate();
      worker = null;
      write({ id: request.id, type: "ready" });
      break;
    }
  } catch (error) {
    write({ id: request.id, type: "error", message: String((error as Error)?.stack ?? error) });
  }
}
