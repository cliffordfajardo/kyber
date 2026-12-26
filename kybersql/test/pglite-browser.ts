// Tabs, as a browser has them, on Node's own BroadcastChannel and Web Locks, with a worker thread for the worker. A tab
// here is a client; IndexedDB is a directory.
import { Worker as Thread } from "node:worker_threads";
import type { PgliteSql } from "../src/pglite/index.ts";
import type { World } from "./pglite-server.ts";

/** The workers there are. */
export const threads = new Set<WebWorker>();
/** A web worker, by what the client uses of one. */
class WebWorker {
  onmessage: ((e: { data: unknown }) => void) | null = null;
  onerror: ((e: Error) => void) | null = null;
  readonly #thread: Thread;
  constructor(url: URL) {
    const entry = new URL(url.href.replace(/\.js$/, ".ts"));
    this.#thread = new Thread(
      `const { parentPort } = require("node:worker_threads");
       const early = []; let on;
       globalThis.self = globalThis;
       globalThis.postMessage = (m) => parentPort.postMessage(m);
       Object.defineProperty(globalThis, "onmessage", { configurable: true, set(f) { on = f; for (const m of early.splice(0)) f({ data: m }); }, get: () => on });
       const post = BroadcastChannel.prototype.postMessage; let mute = false;
       BroadcastChannel.prototype.postMessage = function (m) { if (!mute || !("value" in m || "error" in m)) post.call(this, m); };
       parentPort.on("message", (data) => data.mute ? (mute = true) : on ? on({ data }) : early.push(data));
       import(${JSON.stringify(entry.href)});`,
      { eval: true },
    );
    this.#thread.on("message", (data) => this.onmessage?.({ data }));
    this.#thread.on("error", (e) => this.onerror?.(e as Error));
    threads.add(this);
  }
  postMessage(message: unknown): void {
    this.#thread.postMessage(message);
  }
  /** From now on its answers are lost, as when its tab goes before they are sent. */
  mute(): void {
    this.#thread.postMessage({ mute: true });
  }
  terminate(): void {
    threads.delete(this);
    void this.#thread.terminate();
  }
}

export async function tabs(w: World, dataDir: string, run: (tab: () => PgliteSql) => Promise<void>): Promise<void> {
  Object.assign(globalThis, { location: { href: w.url }, Worker: WebWorker });
  try {
    await run(() => w.device("ada", { dataDir }));
  } finally {
    delete (globalThis as any).location;
    delete (globalThis as any).Worker;
  }
}
