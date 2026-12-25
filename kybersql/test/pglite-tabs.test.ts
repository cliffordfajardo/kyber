// Several tabs on one database: the election, the worker that runs it and the channel between them, as a browser
// has them, on Node's own BroadcastChannel and Web Locks, with a worker thread for the worker. A tab here is a
// client; IndexedDB is a directory.
import assert from "node:assert/strict";
import { Worker as Thread } from "node:worker_threads";
import type { PgliteSql } from "../src/pglite/index.ts";
import { sleep } from "./helpers.ts";
import { list, titles, until, type World, worldOf } from "./pglite-server.ts";

const { live, dir } = await worldOf("kyber_test_pglite_tabs");

const threads = new Set<WebWorker>();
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
       parentPort.on("message", (data) => on ? on({ data }) : early.push(data));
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
  terminate(): void {
    threads.delete(this);
    void this.#thread.terminate();
  }
}

async function tabs(w: World, run: (tab: () => PgliteSql) => Promise<void>): Promise<void> {
  const dataDir = dir();
  Object.assign(globalThis, { location: { href: w.url }, Worker: WebWorker });
  try {
    await run(() => w.device("ada", { dataDir }));
  } finally {
    delete (globalThis as any).location;
    delete (globalThis as any).Worker;
  }
}

live("tabs share one database, see each other's writes, and outlive the one that ran it", (w) =>
  tabs(w, async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one);
    await one`insert into todos ${one({ list_id: id, title: "from one" })}`;
    let seen = 0;
    await two`select title from todos`.watch({ onValue: (rows) => (seen = rows.length) });
    assert.deepEqual(await titles(two), ["from one"]);
    assert.equal(threads.size, 1);
    await one`insert into todos ${one({ list_id: id, title: "again" })}`;
    await until("two is told", () => seen === 2);
    await assert.rejects(two`insert into todos ${two({ list_id: id, title: "" })}`, { name: "PostgresError", code: "23514" });
    // Asked as the worker closes and before there is another, whatever had not begun is run by the next, once.
    const ending = one.end();
    await Promise.all(["a", "b", "c"].map((title) => two`insert into todos ${two({ list_id: id, title })}`));
    await ending;
    await two`insert into todos ${two({ list_id: id, title: "d" })}`;
    await until("two runs it now", () => seen === 6);
    await two.sync();
    assert.deepEqual((await w.sql`select title from todos order by title`).map((t) => t.title), ["a", "again", "b", "c", "d", "from one"]);
    assert.equal(two.status.status, "live");
    await two.end();
    await until("no worker is left", () => threads.size === 0);
  }));

live("forget() in one tab is answered there, ends the others, and leaves nothing for the next", (w) =>
  tabs(w, async (tab) => {
    const [one, two] = [tab(), tab()];
    await list(one);
    await two`select from lists`;
    w.offline();
    await until("offline", () => two.status.status === "connecting");
    await two`insert into lists ${two({ title: "unsent" })}`;
    await assert.rejects(two.forget(), { code: "UNSENT_WRITES" });
    // Refused, it goes on.
    assert.equal((await two`select from lists`).length, 2);
    await two.forget({ force: true });
    await until("one has ended", () => one.status.status === "closed");
    await assert.rejects(one`select 1`, { code: "CONNECTION_ENDED" });
    await until("its worker has gone", () => threads.size === 0);
    w.online();
    const next = tab();
    assert.equal((await next`select from kybersql.changes`).length, 0);
    await next.sync();
    await sleep(0);
    assert.equal((await next`select from lists where title = 'unsent'`).length, 0);
  }));
