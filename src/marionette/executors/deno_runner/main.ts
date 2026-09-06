type ToolRecord = {
  name: string;
  parameters?: string[];
  required?: string[];
  description?: string;
  tags?: string[];
  namespace_description?: string;
};

type Manifest = {
  tools: ToolRecord[];
  workflows?: Array<Record<string, unknown>>;
};

type RequestMessage =
  | { id: string; type: "init"; manifest: Manifest }
  | { id: string; type: "exec"; code: string }
  | { id: string; type: "host.result"; ok: boolean; value?: unknown; error?: Record<string, unknown> }
  | { id: string; type: "close" };

type ResponseMessage =
  | { id: string; type: "ready" }
  | { id: string; type: "event"; kind: "stdout" | "stderr"; data: Record<string, unknown> }
  | { id: string; type: "exec.result"; status: "ok" | "error"; value?: unknown; error?: Record<string, unknown> | null }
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
  buffer += decoder.decode();
  if (buffer) yield buffer;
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
    if (message?.type === "event") {
      write({
        id: String(message.id),
        type: "event",
        kind: message.kind === "stderr" ? "stderr" : "stdout",
        data: (message.data ?? {}) as Record<string, unknown>,
      });
      return;
    }
    const entry = pending.get(String(message?.id));
    if (!entry) return;
    pending.delete(String(message.id));
    if (message.type === "error") entry.reject(new Error(String(message.message ?? "worker error")));
    else entry.resolve(message);
  };
  worker.onerror = (event) => {
    const error = new Error(String(event.message ?? "Deno worker failed"));
    for (const [id, entry] of pending) {
      pending.delete(id);
      entry.reject(error);
    }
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
    request = JSON.parse(line) as RequestMessage;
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
        .then((result: any) => {
          write({
            id: request.id,
            type: "exec.result",
            status: result.status === "error" ? "error" : "ok",
            value: result.value,
            error: result.error ?? null,
          });
        })
        .catch((error) => {
          write({
            id: request.id,
            type: "exec.result",
            status: "error",
            value: null,
            error: { kind: "worker", message: String(error), traceback: null },
          });
        });
      continue;
    }
    if (request.type === "host.result") {
      worker?.postMessage(request);
      continue;
    }
    if (request.type === "close") {
      for (const [id, entry] of pending) {
        pending.delete(id);
        entry.reject(new Error("worker closed"));
      }
      worker?.terminate();
      worker = null;
      break;
    }
  } catch (error) {
    write({ id: request.id, type: "error", message: String((error as Error)?.stack ?? error) });
  }
}
