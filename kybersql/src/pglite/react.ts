// `useLive(query)`: a query on this browser's Postgres, kept current. It is `kybersql/react`'s hook with
// a query in place of a URL.
//
//   const { data: todos } = useLive(sql<Todo[]>`select * from todos where list_id = ${id}`);
//   const { data: todos } = useLive(live(db.select().from(todos)), sql);   // an ORM's names no client
import { useCallback, useState, useSyncExternalStore } from "react";
import { type AdaptedQuery, type AdaptedResult, adaptedProps, adaptedQuery } from "../adapted.ts";
import type { PendingQuery, Sql } from "./index.ts";
import { asked, keyOf } from "./sql.ts";

/**
 * `live`: `data` follows every commit in the browser, with a network or without: `sql.status` is what says
 * whether the server's reach it. `connecting`: no result yet, with `error` where the browser has no tables
 * and could not fetch them so far. `error`: the query failed, and is not run again.
 */
export type LiveState<T> =
  | { readonly status: "connecting"; readonly data: T | undefined; readonly error: Error | undefined }
  | { readonly status: "live"; readonly data: T; readonly error: undefined }
  | { readonly status: "error"; readonly data: T | undefined; readonly error: Error };

/** An ORM's query, its result as the ORM returns it, and the `sql` that runs it: `useLive(live(db.select().from(todos)), sql)`, with `live` from kybersql/drizzle or kybersql/kysely. */
export function useLive<Q extends AdaptedQuery>(query: Q | None, sql: Sql): LiveState<AdaptedResult<Q>>;
/**
 * The query's result, as `{ data, status, error }`: `data` is undefined until its first result, then
 * follows every commit, a new array with its unchanged rows the same objects. The query is written in
 * place, with no list of dependencies: it is another one when its text or its values are. Components
 * that read one query share it. No query, nothing read: ``useLive(id && sql`…`)``.
 */
export function useLive<T extends readonly (object | undefined)[]>(query: PendingQuery<T> | None): LiveState<T>;
export function useLive(query: PendingQuery<any> | AdaptedQuery | None, sql?: Sql): LiveState<any> {
  const [id] = useState(() => ++components);
  const { client, key, watch } = !query ? NOTHING : adaptedQuery(query) ? adapted(query, sql, id) : own(query);
  return useSyncExternalStore(
    // The query of the render that first had this text and these values: any later one is the same.
    useCallback((changed) => (client ? subscribe(client, key, watch!, changed) : () => {}), [client, key]),
    () => (client && sources.get(client)?.get(key)?.state) || CONNECTING,
    () => CONNECTING,
  );
}

type None = null | undefined | false | 0 | "";
type Watch = (options: object) => Promise<{ readonly status: string; readonly data: unknown }>;
/** A query as the hook knows it: the client that runs it, what tells it from that client's others, and how it starts. */
type Query = { client: object | undefined; key: string; watch?: Watch };
const NOTHING: Query = { client: undefined, key: "" };

function own(query: PendingQuery<any>): Query {
  const of = query as unknown as { [asked]?(): Query };
  if (!of[asked]) throw new TypeError("This useLive() takes a query of postgres() from kybersql/pglite. A server's is read by its route's URL, with useLive() from kybersql/react");
  return { ...of[asked](), watch: (options) => query.watch(options) };
}

let components = 0;
/** Each component reads an ORM's query for itself: what maps its rows is made with it, so two of one text may map them otherwise. */
function adapted(query: AdaptedQuery, sql: Sql | undefined, id: number): Query {
  if (!sql) throw new TypeError("This query names no client: name the one that runs it after it, as in useLive(live(query), sql)");
  const { text, params } = adaptedProps(query);
  return { client: sql, key: keyOf([id, text, params]), watch: (options) => sql.watch(query, options) };
}
const CONNECTING: LiveState<any> = { status: "connecting", data: undefined, error: undefined };

/** What a page reads, by the client that reads it and the query. */
const sources = new WeakMap<object, Map<string, Source>>();

function subscribe(client: object, key: string, watch: Watch, changed: () => void): () => void {
  let of = sources.get(client);
  if (!of) sources.set(client, (of = new Map()));
  let source = of.get(key);
  if (!source) of.set(key, (source = new Source(watch)));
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

/** What passes by itself: no network yet in a browser with no tables, or the tab that ran the database closing. */
const PASSING = ["CONNECT_TIMEOUT", "CONNECTION_CLOSED"];

class Source {
  readonly #start: Watch;
  readonly #readers = new Set<() => void>();
  readonly #stop = new AbortController();
  #running = false;
  state = CONNECTING;

  constructor(start: Watch) {
    this.#start = start;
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
      const live = await this.#start({ signal, onValue: show, onError: failed });
      if (live.status === "live") show(Array.isArray(live.data) ? [...live.data] : live.data);
    } catch (e) {
      failed(e);
    }
  }
}
