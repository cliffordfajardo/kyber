// `useLive(query)`: a query on this device's Postgres, kept current. It is `kybersql/react`'s hook with
// a query in place of a URL.
//
//   const { data: todos } = useLive(sql<Todo[]>`select * from todos where list_id = ${id}`);
import { useCallback, useSyncExternalStore } from "react";
import type { PendingQuery } from "./index.ts";
import { asked } from "./sql.ts";

/**
 * `live`: `data` follows every commit on the device, with a network or without: `sql.status` is what says
 * whether the server's reach it. `connecting`: no result yet, with `error` where the device has no tables
 * and could not fetch them so far. `error`: the query failed, and is not run again.
 */
export type LiveState<T> =
  | { readonly status: "connecting"; readonly data: T | undefined; readonly error: Error | undefined }
  | { readonly status: "live"; readonly data: T; readonly error: undefined }
  | { readonly status: "error"; readonly data: T | undefined; readonly error: Error };

/**
 * The query's result, as `{ data, status, error }`: `data` is undefined until its first result, then
 * follows every commit, a new array with its unchanged rows the same objects. The query is written in
 * place, with no list of dependencies: it is another one when its text or its values are. Components
 * that read one query share it. No query, nothing read: ``useLive(id && sql`…`)``.
 */
export function useLive<T extends readonly (object | undefined)[]>(query: PendingQuery<T> | null | undefined | false | 0 | ""): LiveState<T> {
  const { client, key } = query ? (query as unknown as Asked)[asked]() : NOTHING;
  return useSyncExternalStore(
    // The query of the render that first had this text and these values: any later one is the same.
    useCallback((changed) => (query && client ? subscribe(client, key, query, changed) : () => {}), [client, key]),
    () => (client && sources.get(client)?.get(key)?.state) || CONNECTING,
    () => CONNECTING,
  );
}

type Asked = { [asked](): { client: object | undefined; key: string } };
const NOTHING = { client: undefined, key: "" };
const CONNECTING: LiveState<any> = { status: "connecting", data: undefined, error: undefined };

/** What a page reads, by the client that reads it and the query. */
const sources = new WeakMap<object, Map<string, Source>>();

function subscribe(client: object, key: string, query: PendingQuery<any>, changed: () => void): () => void {
  let of = sources.get(client);
  if (!of) sources.set(client, (of = new Map()));
  let source = of.get(key);
  if (!source) of.set(key, (source = new Source(query)));
  source.add(changed);
  return () => {
    source.delete(changed);
    // What unmounts and mounts again in one turn, as React does in strict mode, keeps its live query.
    setTimeout(() => {
      if (source.read || of.get(key) !== source) return;
      of.delete(key);
      source.stop();
    });
  };
}

/** What passes by itself: no network yet on a device with no tables, or the tab that ran the database closing. */
const PASSING = ["CONNECT_TIMEOUT", "CONNECTION_CLOSED"];

class Source {
  readonly #query: PendingQuery<any>;
  readonly #readers = new Set<() => void>();
  readonly #stop = new AbortController();
  #running = false;
  state = CONNECTING;

  constructor(query: PendingQuery<any>) {
    this.#query = query;
  }

  get read(): boolean {
    return this.#readers.size > 0;
  }

  add(changed: () => void): void {
    this.#readers.add(changed);
    // Something new that reads a query that failed runs it again: what it lacked may be there by now.
    if (!this.#running) void this.#watch();
  }
  delete(changed: () => void): void {
    this.#readers.delete(changed);
  }
  stop(): void {
    this.#stop.abort();
  }

  #set(state: LiveState<any>): void {
    this.state = state;
    for (const changed of [...this.#readers]) changed();
  }

  async #watch(): Promise<void> {
    this.#running = true;
    const { signal } = this.#stop;
    const show = (data: unknown) => this.#set({ status: "live", data, error: undefined });
    const failed = (e: unknown) => {
      if (signal.aborted) return;
      const error = e as Error & { code?: string };
      this.#running = PASSING.includes(error.code ?? "");
      this.#set({ status: this.#running ? "connecting" : "error", data: this.state.data, error });
      if (this.#running) void this.#watch();
    };
    try {
      const live = await this.#query.watch({ signal, onValue: show, onError: failed });
      if (live.status === "live") show(live.data);
    } catch (e) {
      failed(e);
    }
  }
}
