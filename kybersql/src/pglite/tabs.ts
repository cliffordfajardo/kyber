// One database for every tab. A device's Postgres is one process with one connection, and IndexedDB
// would let two of them write over each other, so the tabs of one user elect one, whose worker runs it
// (worker.ts), and all of them speak to that worker over a BroadcastChannel. The browser releases
// a tab's Web Locks when it goes, however it goes: that is how the next is elected, and how the worker
// learns that a tab has left a transaction open.
//
// PGlite's own PGliteWorker does as much, but passes on an error's message without its SQLSTATE.
import type { Extension } from "@electric-sql/pglite";
import type { EngineEvent, EngineOptions, Operations } from "./engine.ts";
import { ConnectionError, PostgresError } from "./sql.ts";

/** The browser's own, by what is used of them: this package is compiled without its types. */
export interface Message<T> {
  readonly data: T;
}
interface Worker {
  onmessage: ((e: Message<FromWorker>) => void) | null;
  onerror: ((e: { message?: string }) => void) | null;
  postMessage(message: FromTab): void;
  terminate(): void;
}
declare const Worker: new (url: URL, options: { type: "module" }) => Worker;

/** What runs the operations: the engine in this process, or the elected tab's worker. */
export interface Host {
  call<O extends keyof Operations>(op: O, args: Operations[O]): Promise<any>;
  close(): Promise<void>;
}

/** An extension as a worker can be sent it: its name and where its bundle is. */
export type Sent = { key: string; name: string; bundle: string };

/** What starts a worker. */
export type Started = Omit<EngineOptions, "headers" | "extensions"> & { name: string; extensions: Sent[] };

/** Between a tab and the worker it started: closing it, and the headers only the tab can give. */
export type FromTab = { start: Started } | { close: true } | { headers: number; values?: Record<string, string>; error?: string };
export type FromWorker = { closed: true } | { headers: number } | { failed: string };

/** On the channel, from a tab to whichever worker leads, and back. */
export type Call = { from: string; /** The worker it is for: one that leads after it does not run it unasked. */ to?: string; id: number; op: keyof Operations; args: any };
export type Reply = { leader: string } | /** Whether it was begun: what was not is safe to ask of the next. */ { to: string; id: number; taken: boolean } | { to: string; id: number; value: unknown } | { to: string; id: number; error: Wired } | { emitted: EngineEvent };

/** An error as a message carries it: structured clones keep neither its class nor its fields. */
export interface Wired {
  name: string;
  message: string;
  fields: Record<string, unknown>;
}
export const wired = (e: unknown): Wired => {
  const { name = "Error", message = String(e) } = e as Error;
  const fields = Object.fromEntries(Object.entries(e as object).filter(([k, v]) => k !== "name" && (typeof v === "string" || typeof v === "number")));
  return { name, message, fields };
};
export function unwired({ name, message, fields }: Wired): Error {
  if (name === "PostgresError") return new PostgresError({ ...fields, message, code: String(fields.code) });
  if (name === "ConnectionError") return new ConnectionError(String(fields.code), message);
  return Object.assign(new Error(message), { name }, fields);
}

export const lockOf = (name: string, what = "") => `kybersql:${name}${what && `:${what}`}`;

/** The worker closed with this begun, and its answer lost. */
const unknown = () => new ConnectionError("CONNECTION_CLOSED", "The tab that ran the database closed before it answered: whether the statement ran is unknown");

/** What only reads may be asked again of the next leader; anything else may have been done. A function a SELECT calls may write, so the next runs it read-only, where it fails instead. */
const again = ({ op, args }: Pick<Call, "op" | "args">) => op === "hello" || op === "sync" || op === "heard" || (op === "query" && args.tx === undefined && (args.watch || /^\s*(select|table|values|show)\b/i.test(args.text)));

export class Tabs implements Host {
  readonly #name: string;
  readonly #id = crypto.randomUUID();
  readonly #channel: BroadcastChannel;
  readonly #headers: EngineOptions["headers"];
  readonly #calls = new Map<number, { call: Call; taken: boolean; resolve(value: unknown): void; reject(e: unknown): void }>();
  readonly #ended = new AbortController();
  #worker: Worker | undefined;
  #leader: string | undefined;
  #last = 0;
  #closing: (() => void) | undefined;

  constructor(options: Omit<Started, "extensions"> & { extensions: Record<string, Extension>; headers: EngineOptions["headers"] }, emit: (event: EngineEvent) => void) {
    const { headers, extensions, ...start } = options;
    this.#name = options.name;
    this.#headers = headers;
    this.#channel = new BroadcastChannel(lockOf(this.#name));
    const hear = (e: unknown) => {
      const { data } = e as Message<Reply>;
      if ("emitted" in data) return emit(data.emitted);
      if ("leader" in data) return this.#follow(data.leader);
      if (!("to" in data) || data.to !== this.#id) return;
      const waiting = this.#calls.get(data.id);
      if ("taken" in data) return void (waiting && (waiting.taken = data.taken));
      this.#calls.delete(data.id);
      if ("error" in data) waiting?.reject(waiting.call.args.again && data.error.fields.code === "25006" ? unknown() : unwired(data.error));
      else waiting?.resolve(data.value);
    };
    const { signal } = this.#ended;
    const held = () => new Promise<void>((done) => signal.addEventListener("abort", () => done(), { once: true }));
    // Held for as long as the tab lives: whoever is given it next knows the tab has gone, so nobody hears of the tab before it has it.
    void navigator.locks.request(lockOf(this.#name, this.#id), () => {
      if (signal.aborted) return;
      this.#channel.onmessage = hear;
      // Any worker that leads already says so.
      this.#channel.postMessage({ from: this.#id, id: 0, op: "hello", args: {} } satisfies Call);
      return held();
    });
    void navigator.locks
      .request(lockOf(this.#name), { signal }, async () => {
        const sent = await Promise.all(Object.entries(extensions).map(([key, e]) => sendable(key, e)));
        if (signal.aborted) return;
        await this.#lead({ ...start, extensions: sent });
      })
      .catch((e: Error) => signal.aborted || this.#fail(e));
    void this.call("hello", {}).catch(() => {});
  }

  /** Runs the database in a worker of this tab's until the client ends. */
  async #lead(start: Started): Promise<void> {
    // Written out, since bundlers look for exactly this to find the worker.
    const worker = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
    this.#worker = worker;
    const closed = new Promise<void>((done) => (this.#closing = done));
    worker.onmessage = async ({ data }: Message<FromWorker>) => {
      if ("closed" in data) return this.#closing?.();
      if ("failed" in data) return this.#fail(new ConnectionError("CONNECTION_FAILED", data.failed));
      const answer = await this.#headers().then(
        (values) => ({ headers: data.headers, values }),
        (e: unknown) => ({ headers: data.headers, error: String((e as Error)?.message ?? e) }),
      );
      worker.postMessage(answer satisfies FromTab);
    };
    worker.onerror = (e) => this.#fail(new ConnectionError("CONNECTION_FAILED", `The worker that runs this device's Postgres could not start${e.message && `: ${e.message}`}`));
    worker.postMessage({ start } satisfies FromTab);
    this.#ended.signal.addEventListener("abort", () => worker.postMessage({ close: true } satisfies FromTab), { once: true });
    await closed;
    worker.terminate();
  }

  /** Another worker leads now: what was asked of the last is asked again, or is lost with it. */
  #follow(leader: string): void {
    if (leader === this.#leader) return;
    this.#leader = leader;
    for (const [id, waiting] of [...this.#calls]) {
      if (!waiting.taken || again(waiting.call)) {
        if (waiting.taken && waiting.call.op === "query") waiting.call.args = { ...waiting.call.args, again: true };
        waiting.taken = false;
        this.#channel.postMessage({ ...waiting.call, to: leader });
      } else {
        this.#calls.delete(id);
        waiting.reject(unknown());
      }
    }
  }

  #fail(e: unknown): void {
    for (const { reject } of this.#calls.values()) reject(e);
    this.#calls.clear();
  }

  call<O extends keyof Operations>(op: O, args: Operations[O]): Promise<any> {
    if (this.#ended.signal.aborted) return Promise.reject(new ConnectionError("CONNECTION_ENDED", "The client has ended"));
    return new Promise((resolve, reject) => {
      const call: Call = { from: this.#id, id: ++this.#last, op, args };
      if (this.#leader !== undefined) this.#channel.postMessage({ ...call, to: this.#leader });
      // Once it is sent, so that what cannot be is refused alone.
      this.#calls.set(call.id, { call, taken: false, resolve, reject });
    });
  }

  async close(): Promise<void> {
    if (this.#ended.signal.aborted) return;
    const closed = this.#worker && new Promise<void>((done) => {
      const last = this.#closing!;
      this.#closing = () => (last(), done());
    });
    this.#ended.abort();
    this.#fail(new ConnectionError("CONNECTION_ENDED", "The client has ended"));
    await closed;
    this.#channel.close();
  }
}

/** An extension's name and bundle, which is all a worker needs to load it, and all that can be sent there. */
async function sendable(key: string, extension: Extension): Promise<Sent> {
  const { bundlePath, init, namespaceObj } = await extension.setup(undefined as never, {});
  if (!bundlePath || init || namespaceObj) throw new TypeError(`The extension ${key} runs JavaScript of its own, which cannot be sent to the worker that runs the database`);
  return { key, name: extension.name, bundle: bundlePath.href };
}
