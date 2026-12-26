// Tabs, as a browser has them, on Node's own BroadcastChannel and Web Locks, with a worker thread for the worker. A tab
// here is a client; IndexedDB is a directory.
import assert from "node:assert/strict";
import { Worker as Thread } from "node:worker_threads";
import type { PgliteSql } from "../src/pglite/index.ts";
import { sleep } from "./helpers.ts";
import { list, until, type World } from "./pglite-server.ts";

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

/** A tab's ORM: how it adds a finished todo in a transaction, with `undo` awaited before it commits, and the titles its live query shows. */
export interface OrmTab {
  add(title: string, undo: () => Promise<void>): Promise<unknown>;
  titles(): readonly string[];
  close(): Promise<unknown>;
}

/** Two tabs write through an ORM with no network, their transactions overlapping, a third of them undone. Both show what was kept, and the server has each once. */
export const twoTabWrites = (w: World, dataDir: string, orm: (sql: PgliteSql, listId: string) => Promise<OrmTab>): Promise<void> =>
  tabs(w, dataDir, async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one, false);
    await one.sync();
    await two`select from lists`;
    const both = [await orm(one, id), await orm(two, id)] as const;
    w.offline();
    const undone = (i: number) => i % 3 === 0;
    const wrote = await Promise.allSettled(
      Array.from({ length: 24 }, (_, i) =>
        both[i % 2]!.add(`t${i}`, async () => {
          await sleep(i % 5);
          if (undone(i)) throw new Error("undone");
        }),
      ),
    );
    wrote.forEach((r, i) => assert.equal(r.status, undone(i) ? "rejected" : "fulfilled", r.status === "rejected" ? String(r.reason) : `t${i}`));
    const kept = wrote.flatMap((_, i) => (undone(i) ? [] : `t${i}`)).sort();
    await until("both tabs show them", () => both.every((t) => t.titles().length === kept.length));
    assert.equal((await w.sql`select from todos`).length, 0);
    w.online();
    await one.sync();
    assert.deepEqual((await w.sql`select title from todos where done order by title collate "C"`).map((t) => t.title), kept);
    await w.sql`insert into todos (list_id, title, done) values (${id}, 'theirs', true)`;
    await until("and what the server adds", () => both.every((t) => t.titles().at(-1) === "theirs"));
    for (const t of both) await t.close();
  });
