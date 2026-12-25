// Reads the databases `kybersql/pglite` has open on this origin, from beside the app.
//
// The tabs of one user already share one Postgres, over a BroadcastChannel to the worker that runs it
// (kybersql/src/pglite-tabs.ts). This speaks on that channel as one more tab, but never stands for
// election: a leader needs the app's own headers and extensions. It sends SELECTs and no writes.
import type { SyncStatus } from "kybersql/pglite";
import type { Reply } from "../../../kybersql/src/pglite-tabs.ts";

type Row = Record<string, string | null>;

const PREFIX = "kybersql:";
const DATABASE = ":database";

/** The databases open now, by the Web Lock that the worker of each holds. */
export async function databases(): Promise<string[]> {
  const { held = [] } = await navigator.locks.query();
  return held.flatMap(({ name = "" }) => (name.startsWith(PREFIX) && name.endsWith(DATABASE) ? [name.slice(PREFIX.length, -DATABASE.length)] : [])).sort();
}

export class Observer {
  readonly #id = crypto.randomUUID();
  readonly #channel: BroadcastChannel;
  readonly #calls = new Map<number, { op: string; args: object; resolve(value: any): void; reject(e: Error): void }>();
  readonly #ended = new AbortController();
  #leader: string | undefined;
  #last = 0;
  readonly #listeners = new Set<() => void>();
  status: SyncStatus | undefined;

  constructor(name: string) {
    this.#channel = new BroadcastChannel(PREFIX + name);
    this.#channel.onmessage = ({ data }: MessageEvent<Reply>) => {
      if ("emitted" in data) {
        if (data.emitted.event === "status") this.status = data.emitted.status;
        this.#changed();
      } else if ("leader" in data) {
        if (data.leader === this.#leader) return;
        this.#leader = data.leader;
        for (const id of this.#calls.keys()) this.#send(id);
        this.#ask();
      } else if ("to" in data && data.to === this.#id && !("taken" in data)) {
        const call = this.#calls.get(data.id);
        this.#calls.delete(data.id);
        if ("error" in data) call?.reject(new Error(data.error.message));
        else call?.resolve(data.value);
      }
    };
    // The worker takes a tab whose lock is free to have gone.
    const { signal } = this.#ended;
    navigator.locks
      .request(`${PREFIX}${name}:${this.#id}`, { signal }, () => new Promise<void>((done) => (signal.aborted ? done() : signal.addEventListener("abort", () => done()))))
      .catch(() => {}); // Closed before the lock was given.
    this.#channel.postMessage({ from: this.#id, id: 0, op: "hello", args: {} });
  }

  /** Calls `f` after each commit on the device, and each change of `status`. */
  subscribe(f: () => void): () => void {
    this.#listeners.add(f);
    return () => void this.#listeners.delete(f);
  }

  /** A worker has just begun to lead, and may have nothing to say until something changes. */
  #ask(): void {
    this.#call("hello", {}).then((status: SyncStatus) => {
      this.status = status;
      this.#changed();
    }, () => {});
  }

  #changed(): void {
    for (const f of this.#listeners) f();
  }

  async select(text: string): Promise<{ columns: string[]; rows: Row[] }> {
    const { fields, rows } = await this.#call("query", { text, params: [], simple: false });
    const columns = fields.map(([name]: [string]) => name);
    return { columns, rows: rows.map((r: (string | null)[]) => Object.fromEntries(r.map((v, i) => [columns[i], v]))) };
  }

  close(): void {
    this.#ended.abort();
    this.#channel.close();
    for (const { reject } of this.#calls.values()) reject(new Error("The observer has closed"));
    this.#calls.clear();
  }

  #call(op: string, args: object): Promise<any> {
    return new Promise((resolve, reject) => {
      const id = ++this.#last;
      this.#calls.set(id, { op, args, resolve, reject });
      if (this.#leader) this.#send(id);
    });
  }

  #send(id: number): void {
    const { op, args } = this.#calls.get(id)!;
    this.#channel.postMessage({ from: this.#id, to: this.#leader, id, op, args });
  }
}
