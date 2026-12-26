// `kybersql/pglite`: the same `sql`, on a Postgres in the browser that works offline and keeps itself in step
// with yours, through a route of your server that `syncTables()` from `kybersql/pglite/server` answers.
//
//   const sql = postgres("/api/sync", { pglite: { user: session.userId } });
//   await sql`insert into todos ${sql({ title })}`;
//   await sql`select * from todos order by created_at`.watch({ key: (t) => t.id, onValue: render });
//
// Every statement runs here, on PGlite, whether or not there is a network. engine.ts keeps the rows in
// step, tabs.ts shares one database between tabs, and sql.ts is the tag. It imports nothing of Node's.
import type { Extension } from "@electric-sql/pglite";
import type pg from "postgres";
import type { Helper } from "postgres";
import { type AdaptedList, type AdaptedQuery, type AdaptedResult, adaptedProps, adaptedQuery } from "../adapted.ts";
import { diff } from "../diff.ts";
import type { LiveBatch, LiveEvent, LiveQuery, LiveQueryOptions, LiveStatus, SyncOptions, WatchHandlers } from "../live.ts";
import { Engine, type EngineEvent, type RawChange, type RawResult, type SyncStatus } from "./engine.ts";
import { asked, Builder, type Built, build, type Connection, connection, ConnectionError, controls, generic, Identifier, isTemplate, Join, JOIN, keyOf, Parameter, type Raw, reader, type Template } from "./sql.ts";
import { type Host, Tabs } from "./tabs.ts";
import type { Text } from "./wire.ts";

export { ConnectionError, type Parameter, PostgresError } from "./sql.ts";
export type { SyncStatus } from "./engine.ts";
export type { LiveBatch, LiveEvent, LiveStatus, SyncOptions } from "../live.ts";
export type { Helper } from "postgres";

/** What the Postgres on the device needs, and one of a server's does not: every option here is new, whatever postgres.js calls by the same name. */
export interface PgliteOptions {
  /**
   * Whose rows these are: the id that `syncTables()` is given as `user` on the server. Each user of a browser has a database of
   * their own there, and one user's unsent writes wait for that user.
   */
  user?: string;
  /** PGlite's builds of the extensions your tables use: `{ vector }` from `@electric-sql/pglite-pgvector`. */
  extensions?: Record<string, Extension>;
  /** Sent with every request to the route, and asked for again at each: `() => ({ authorization: … })` sends a renewed token. */
  headers?: Record<string, string> | (() => Record<string, string> | Promise<Record<string, string>>);
  /** `include` sends cookies to another origin. */
  credentials?: "include" | "same-origin" | "omit";
  /** Where PGlite keeps the database: IndexedDB under a name of the URL's and the user's in a browser, memory elsewhere. A path keeps it on disk in Node. */
  dataDir?: string;
  /** How long a query waits, in milliseconds, on a device that has never been synced, before it rejects: 30 seconds by default. Once it has been, none waits for the network. */
  initialSyncTimeout?: number;
  /** Called with each change of `sql.status`. */
  onStatus?: (status: SyncStatus) => void;
  /**
   * Called with a write the server refused, which has been undone here. Told once, in whichever tabs are
   * open. The device keeps it until this has returned, or resolved: one refused while no tab was open, or
   * none had this handler, is told when one next has.
   */
  onRefused?: (refused: RefusedWrite) => void;
  /** Called where a write of this device's went over a change someone else had made to the same column of the same row. */
  onConflict?: (conflict: Conflict) => void;
}

/** Outside `pglite`, an option means what it means to postgres.js. This client takes none of those yet. */
export interface Options {
  pglite?: PgliteOptions;
}

const PGLITE: Record<keyof PgliteOptions, true> = { user: true, extensions: true, headers: true, credentials: true, dataDir: true, initialSyncTimeout: true, onStatus: true, onRefused: true, onConflict: true };

/** An option ignored is worst where it is `user`: two people of one browser would share a database. */
function known({ pglite = {}, ...others }: Options): PgliteOptions {
  const [other] = Object.keys(others);
  if (other !== undefined) throw new TypeError(`Unknown option "${other}". ${Object.hasOwn(PGLITE, other) ? `Did you mean pglite.${other}?` : "postgres() from kybersql/pglite takes its options in { pglite: { … } }"}`);
  const wrong = Object.keys(pglite).find((name) => !Object.hasOwn(PGLITE, name));
  if (wrong !== undefined) throw new TypeError(`Unknown option "pglite.${wrong}". There are ${Object.keys(PGLITE).join(", ")}`);
  return pglite;
}

/** What one transaction did to one row: the values it wrote, and for an update or a delete, those it wrote over. */
export interface RowWrite {
  /** `schema.name`. */
  table: string;
  kind: "insert" | "update" | "delete";
  key: Record<string, unknown>;
  values?: Record<string, unknown>;
  previous?: Record<string, unknown>;
}

/** A transaction the server refused, whole. */
export interface RefusedWrite {
  /** The SQLSTATE: 42501 for a policy or a grant, 23505 for a unique value taken, 02000 for a row that is gone, 40001 for a conflict where `syncTables()` refuses them. */
  code: string;
  message: string;
  table?: string;
  column?: string;
  constraint?: string;
  writes: RowWrite[];
}

export interface Conflict {
  table: string;
  key: Record<string, unknown>;
  /** Each column this device's value replaced someone else's in. */
  columns: Record<string, { mine: unknown; theirs: unknown }>;
}

/** A row nobody has typed. It is written here, rather than taken from postgres.js, so that a package that exports a query can name it. */
export interface Row {
  [column: string]: any;
}
type Rows = readonly (object | undefined)[];
/** What a statement did, beside its rows. */
interface ResultMeta {
  /** The rows it returned, or changed. */
  readonly count: number;
  readonly command: string;
  readonly columns: readonly { readonly name: string; readonly type: number }[];
}
/** A query's rows, with what it did: postgres.js's, less what only a connection to a server has. */
export type RowList<T extends Rows> = T & Iterable<NonNullable<T[number]>> & ResultMeta;

/** What a template takes, as postgres.js types it. */
type Value = pg.ParameterOrFragment<never> | Parameter | Fragment | readonly Fragment[];
/** What stands for `$1`, `$2` in a text. */
type Params = readonly pg.ParameterOrJSON<never>[];
export type WatchOptions<T, L extends boolean = true> = Pick<LiveQueryOptions<T, L>, "key" | "signal" | "onError"> & WatchHandlers<T, L>;

/** A live query on the device: kybersql's handle, less what only a server has. Its `sync()` waits for the server, as kybersql's does, and so rejects with no network. */
export type LocalLiveQuery<T, L extends boolean = true> = Pick<LiveQuery<T, L>, "status" | "initialData" | "data" | "sync" | "close" | "batches" | typeof Symbol.asyncIterator | typeof Symbol.asyncDispose>;

/** A query in a transaction, which cannot be live: nobody else can see its rows yet. */
export interface Statement<T extends Rows> extends Promise<RowList<T>> {
  /** Sends it now rather than when it is awaited. */
  execute(): this;
  /** Each row as an array of its values. */
  values(): Promise<T[number][keyof T[number]][][] & ResultMeta>;
  /** Sends it as text alone, which allows several statements. */
  simple(): this;
  /** Fragments or values joined by this one: `` sql` and `.join(filters) ``. */
  join(items: readonly (Value | false | null | undefined)[]): Fragment;
}

/** A piece of a query, for another to hold. */
export type Fragment = Statement<any>;

/** A query, sent when it is awaited, or a fragment of another. */
export interface PendingQuery<T extends Rows> extends Statement<T> {
  /** The query, live: its rows now, then again after every commit that changes them, whichever tab or user made it. */
  watch(options?: WatchOptions<T>): Promise<LocalLiveQuery<T>>;
  /** Row changes after the first result. */
  changes(options?: Pick<WatchOptions<T>, "key" | "signal">): AsyncIterable<LiveEvent<T, true>>;
}

/**
 * The tag, on the client and in a transaction. These are methods because TypeScript compares a method's
 * parameters either way round. The parameters of a plain function type it compares strictly, and there
 * kybersql's `sql`, which takes fragments of its own alone, would not be a `Sql` of this module's.
 */
interface Tags {
  live<T extends Rows = Row[]>(template: TemplateStringsArray, ...values: readonly Value[]): PendingQuery<T>;
  once<T extends Rows = Row[]>(template: TemplateStringsArray, ...values: readonly Value[]): Statement<T>;
}
type LiveTag = Tags["live"];
type Tag = Tags["once"];

/** Columns of a row, one by one or as a list. */
type Columns<T> = readonly (keyof T & string)[] | [readonly (keyof T & string)[]];
/** Not a template, which only the tag takes: `` sql`…${undefined}` `` would otherwise pass for a helper. */
type NoTemplate = { readonly raw?: never };

/** What `sql` has beside the tag, on the client and in a transaction. */
interface Helpers {
  /** A name, quoted. */
  (name: string): Helper<string, []>;
  /** Rows, a list, or a row, as the words before it need: `insert into t ${sql(row)}`, `set ${sql(row, "title")}`, `in ${sql(ids)}`. */
  <T extends object, K extends Columns<T>>(rows: readonly T[], ...columns: K): Helper<readonly T[], K>;
  <T extends readonly unknown[]>(list: T & NoTemplate): Helper<T, []>;
  <T extends object, K extends Columns<T>>(row: T & NoTemplate & { [Symbol.iterator]?: never }, ...columns: K): Helper<T, K>;
  /** SQL from a string: never with a user's values in the string itself. */
  unsafe<T extends Rows = Row[]>(query: string, parameters?: Params): Statement<T>;
  json(value: pg.JSONValue): Parameter;
  typed(value: unknown, oid: number): Parameter;
}

/** A transaction's result, its promises awaited where it is a list of them, as kybersql's is. */
type Unwrapped<T> = T extends readonly any[] ? { -readonly [K in keyof T]: Awaited<T[K]> } : T;

/** A transaction, of this client or of kybersql's. The server makes a device's one of its own. */
export interface TransactionSql extends Tag, Helpers {
  /** Undoes what `run` did, and no more, when it throws. */
  savepoint<T>(run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  savepoint<T>(name: string, run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  /** A savepoint, so that a function that begins a transaction can be called in one. A mode is the transaction's own, or refused. */
  begin<T>(run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  begin<T>(mode: string, run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  /**
   * Undoes the transaction, or the savepoint it is called in, without throwing: `begin()` resolves with
   * what `run` returns. A query made after it is not sent, and rejects with `TRANSACTION_ROLLED_BACK`.
   */
  rollback(): Promise<void>;
}

/**
 * What `sql` does on the server and in the browser alike: kybersql's client is one of these, and so is this
 * module's, so a function that takes it runs on both. What only a device has is in `PgliteSql`.
 */
export interface Sql extends LiveTag, Tag, Helpers, AsyncDisposable {
  unsafe<T extends Rows = Row[]>(query: string, parameters?: Params): PendingQuery<T>;
  /**
   * Runs `run` in a transaction, committed when it resolves and rolled back when it throws. The server
   * takes it or refuses it whole. The device has one connection: use the `sql` it is given, since the
   * outer one waits for the transaction to end.
   */
  begin<T>(run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  begin<T>(mode: string, run: (sql: TransactionSql) => T | Promise<T>): Promise<Unwrapped<T>>;
  /** A query, live: `` sql.watch`…` `` is `` sql`…`.watch() ``. */
  watch<T extends Rows = Row[]>(template: TemplateStringsArray, ...values: readonly Value[]): Promise<LocalLiveQuery<T>>;
  watch<T extends Rows>(query: PendingQuery<T>, options?: WatchOptions<T>): Promise<LocalLiveQuery<T>>;
  /** A plain SQL string, live: `sql.watch("select … where owner = $1", [owner], options)`. */
  watch<T extends Rows = Row[]>(query: string, parameters?: Params, options?: WatchOptions<T>): Promise<LocalLiveQuery<T>>;
  /** A plain SQL string with no parameters, live: `sql.watch("select …", options)`. */
  watch<T extends Rows = Row[]>(query: string, options: WatchOptions<T>): Promise<LocalLiveQuery<T>>;
  /** An ORM's query, live, its rows as the ORM returns them: `sql.watch(live(db.select().from(todos)))`, with `live` from kybersql/drizzle or kybersql/kysely. */
  watch<Q extends AdaptedQuery>(query: Q, options?: WatchOptions<AdaptedResult<Q>, AdaptedList<Q>>): Promise<LocalLiveQuery<AdaptedResult<Q>, AdaptedList<Q>>>;
  /** Closes the client. What a device has not sent stays there, and goes when it is next opened. */
  end(): Promise<void>;
}

/** What `postgres()` returns: `Sql`, and what only a device has. */
export interface PgliteSql extends Sql {
  /**
   * Resolves once every write made here before the call has reached the server or been refused, and
   * every commit the server had by then is here. Rejects after `timeout` milliseconds, 10,000 by default.
   */
  sync(options?: SyncOptions): Promise<void>;
  /** Whether the device follows the server, and what it has yet to send. */
  readonly status: SyncStatus;
  /** Closes the client and deletes everything its database holds, the app's own tables too: for signing out. Refused while writes are unsent, unless forced. */
  forget(options?: { force?: boolean }): Promise<void>;
}

/**
 * A Postgres on this device, in step with yours. `url` is the route that `syncTables()` answers. It returns
 * at once: the first query on a new device waits for its tables, and every other runs on what is here.
 */
export function postgres(url: string, options: Options = {}): PgliteSql {
  const { user = "", extensions = {}, headers, credentials, dataDir, initialSyncTimeout = 30_000, onStatus, onRefused, onConflict } = known(options);
  if (typeof url !== "string" || !url || /^postgres(ql)?:/.test(url)) throw new TypeError("postgres() from kybersql/pglite takes the URL of a route that syncTables() answers");
  const { location, navigator } = globalThis as { location?: { href: string }; navigator?: { locks?: unknown } };
  const route = location ? new URL(url, location.href).href : url;
  // A page rendered on a server makes its client there too, and asks nothing of it.
  const nowhere = !location && !/^https?:/.test(route);

  const watches = new Set<Watch<any>>();
  let status: SyncStatus = { status: "connecting", unsent: 0, error: undefined };
  const say = (next: SyncStatus) => {
    status = next;
    onStatus?.(next);
  };
  const told = new Set<number>();
  /** This client's own forget() ends it once it has been answered; another tab's ends it at once. */
  let forgetting = false;
  let warned = false;
  const hear = (e: EngineEvent) => {
    if (e.event === "status") say(e.status);
    else if (e.event === "changed") for (const w of watches) w.stale();
    else if (e.event === "conflict") {
      const { table, key, columns } = e.conflict;
      if (onConflict) void (async () => onConflict({ table, key: values(key), columns: Object.fromEntries(Object.entries(columns).map(([n, { mine, theirs }]) => [n, { mine: value(mine), theirs: value(theirs) }])) }))();
      else if (!warned) {
        warned = true;
        console.warn(`A write to ${table} replaced what someone else had written to ${Object.keys(columns).join(", ")} meanwhile. postgres(url, { pglite: { onConflict } }) hears of each; this is said once.`);
      }
    } else if (e.event === "refused") {
      const { seq, refusal, changes } = e.refused;
      if (told.has(seq)) return;
      told.add(seq);
      // An app's own error is the page's to hear of, and leaves the refusal to be told again.
      if (onRefused)
        void (async () => {
          await onRefused({ ...refusal, writes: changes.map(rowWrite) });
          await host.call("heard", { seq }).catch(() => {});
        })();
      else
        console.warn(`The server refused a write to ${[...new Set(changes.map((c) => c.table))].join(", ")}, which has been undone here: ${refusal.message} (${refusal.code}). postgres(url, { pglite: { onRefused } }) hears of these, and until it does the device keeps them.`);
    } else if (!forgetting) void end();
  };

  const common = { url: route, user, credentials, initialSyncTimeout, headers: async () => (typeof headers === "function" ? headers() : (headers ?? {})) };
  const tabbed = location !== undefined && "Worker" in globalThis && typeof BroadcastChannel !== "undefined";
  if (tabbed && !navigator?.locks) throw new Error("kybersql/pglite needs a secure context, https or localhost: a browser gives Web Locks, which let one tab run the database, to nothing else");
  const { host: at, pathname } = new URL(route, "http://nowhere");
  const name = `${at}${pathname}:${user}`;
  const host: Host = nowhere
    ? { call: async () => Promise.reject(new TypeError(`Outside a browser, the route's URL is a whole one: ${route} is a path`)), close: async () => {} }
    : tabbed
    ? new Tabs({ ...common, name, extensions, dataDir: dataDir ?? `idb://kybersql-${encodeURIComponent(name)}` }, hear)
    : inProcess(new Engine({ ...common, extensions, dataDir }, hear));

  let ending: Promise<void> | undefined;
  const end = () =>
    (ending ??= (async () => {
      for (const w of [...watches]) w.ended(undefined);
      await host.close();
      if (status.status !== "closed") say({ ...status, status: "closed", error: undefined });
    })());

  const tag = (run: Run, watch?: OpenWatch) => {
    const query = (strings: readonly string[], args: readonly unknown[], tagged: boolean, raw?: Raw) => new Query(strings, args, tagged, run, watch, raw);
    const sql = (first: any, ...rest: unknown[]) => {
      if (Array.isArray(first?.raw)) return query(first as unknown as string[], rest, true);
      return typeof first === "string" && !rest.length ? new Identifier(first) : new Builder(first, rest);
    };
    return Object.assign(sql, {
      // `raw` is drizzle.ts's.
      unsafe: (text: string, parameters: readonly unknown[] = [], { raw }: { raw?: Raw } = {}) => (parameters.length ? query([text], parameters, false, raw) : query([text], [], false, raw).simple()),
      json: (x: unknown) => new Parameter(x, 3802),
      typed: (x: unknown, oid: number) => new Parameter(x, oid),
    });
  };

  /** The transactions open here, which every statement outside them waits for. */
  let transactions = 0;
  const patiently = <T>(asked: Promise<T>): Promise<T> => {
    if (!transactions) return asked;
    const timer = setTimeout(
      () => console.warn(`A statement has waited ${WAITED_MS / 1000} s for a transaction of this client to end. Inside sql.begin(), use the sql it gives you: the transaction waits for one made on the outer sql, which waits for the transaction.`),
      WAITED_MS,
    );
    return asked.finally(() => clearTimeout(timer));
  };
  const begin = async (mode: string): Promise<string> => {
    const tx: string = await patiently(host.call("begin", { mode }));
    transactions++;
    return tx;
  };
  const catchUp = ({ timeout = 10_000 }: SyncOptions = {}): Promise<void> => host.call("sync", { timeout });
  const call = async (built: Built, simple: boolean, tx?: string, watch = false): Promise<RawResult | RawResult[]> => {
    if (controls(built.text, tx !== undefined)) throw tx === undefined ? generic("UNSAFE_TRANSACTION", "A transaction begins with sql.begin(): every tab shares the device's one connection, and would be in one begun by a statement") : new TypeError("A transaction ends with its function: it commits when the function resolves, and rolls back when it throws");
    return host.call("query", { ...built, simple, ...(tx !== undefined && { tx }), ...(watch && { watch }) });
  };
  const openWatch: OpenWatch = async (built, options, decode) => {
    if (ending) throw new ConnectionError("CONNECTION_ENDED", "The client has ended");
    const watch = new Watch<any>(() => call(built, false, undefined, true) as Promise<RawResult>, options, () => watches.delete(watch), catchUp, decode);
    // Heard from before its first rows are read, so that no change falls between.
    watches.add(watch);
    await patiently(watch.open());
    return watch;
  };

  /**
   * Runs `run` in the transaction `tx`, begun in `mode`. The rules are those of postgres.js's `scope`, which
   * kybersql's own transactions keep: a query that failed fails its scope, caught or not, and a scope that
   * was rolled back sends nothing more.
   */
  const transaction = (tx: string, mode: string, run: Scoped): Promise<unknown> => {
    let savepoints = 0;
    const plainly = async (text: string) => void (await call({ text, params: [] }, true, tx));

    const scope = async (run: Scoped, name?: string, above = () => false, outer = () => false): Promise<unknown> => {
      let failure: { e: unknown } | undefined;
      let rolled: Promise<void> | undefined;
      let refused: Error | undefined;
      let ended = false;
      const stopped = () => rolled !== undefined || above();
      const over = () => ended || outer();
      if (above()) throw rolledBack();

      const undo = (): Promise<void> => (name ? plainly(`rollback to ${name}`) : host.call("end", { tx, commit: false }));
      const send: Run = async (built, simple) => {
        if (stopped()) throw (refused ??= rolledBack());
        if (over()) throw generic("UNSAFE_TRANSACTION", "The transaction has ended");
        try {
          return await call(built(), simple, tx);
        } catch (e) {
          failure ??= { e };
          throw e;
        }
      };
      const nest = (run: Scoped, label?: string) => scope(run, `"s${savepoints++}${label ? `_${label.replaceAll('"', '""')}` : ""}"`, stopped, over);
      const sql = Object.assign(tag(send), {
        savepoint: async (...args: [Scoped] | [string, Scoped]) => (args.length === 1 ? nest(args[0]) : nest(args[1], args[0])),
        begin: async (...args: [Scoped] | [string, Scoped]) => {
          const [asked, run] = args.length === 1 ? ["", args[0]] : args;
          if (normal(asked) && normal(asked) !== normal(mode)) throw generic("NESTED_TRANSACTION_MODE", "A nested transaction runs in a savepoint, which can not change the transaction mode");
          return nest(run);
        },
        rollback: async () => {
          if (!rolled && over()) throw generic("UNSAFE_TRANSACTION", "The transaction has ended");
          return (rolled ??= undo());
        },
      });

      if (name) await plainly(`savepoint ${name}`);
      let result: unknown;
      try {
        result = await settled(run(sql as unknown as TransactionSql));
        // Postgres commits nothing after it.
        if (failure && !stopped()) throw failure.e;
      } catch (e) {
        ended = true;
        await (stopped() ? rolled : undo())?.catch(() => {});
        // What came after a failure was refused for it alone.
        throw failure && (e as { code?: unknown } | null)?.code === "25P02" ? failure.e : e;
      }
      if (stopped()) {
        await rolled;
        if (refused) throw refused;
      } else if (!name) {
        ended = true;
        await host.call("end", { tx, commit: true }).catch((e) => {
          // A query nobody waited for had failed.
          throw e?.code === "25P02" ? generic("TRANSACTION_ROLLED_BACK", "The transaction was rolled back instead of committed") : e;
        });
      }
      return result;
    };
    return scope(run);
  };

  const sql = Object.assign(
    tag((built, simple) => patiently(call(built(), simple)), openWatch),
    {
      async begin(...args: [Scoped] | [string, Scoped]) {
        const [mode, run] = args.length === 1 ? ["", args[0]] : args;
        const tx = await begin(normal(mode));
        try {
          return await transaction(tx, mode, run);
        } finally {
          transactions--;
        }
      },
      async watch(first: any, ...rest: any[]) {
        if (Array.isArray(first?.raw)) return (sql as any)(first, ...rest).watch();
        if (typeof first === "string") {
          const [parameters, options] = Array.isArray(rest[0]) ? rest : [[], rest[0]];
          return openWatch(build({ [isTemplate]: true, strings: [first], args: parameters, tagged: false }), options ?? {});
        }
        if (adaptedQuery(first)) {
          const { text, params, rows, row, result, raw } = adaptedProps(first);
          const read = (of: RawResult): RowReader => {
            const one = rowReader(of, rows === "array", raw?.read);
            return row ? (x) => row(one(x)) : one;
          };
          return openWatch(build({ [isTemplate]: true, strings: [text], args: params, tagged: false, raw }), rest[0] ?? {}, { read, result });
        }
        if (!(first instanceof Query)) throw new TypeError("sql.watch() takes a query of this sql's, an ORM's as live(query), or SQL as text. Standard Queries do not run on a device yet");
        if (!first.isOf(openWatch)) throw new TypeError("A query runs on the client that made it, as its user: watch it through that sql");
        return first.watch(rest[0]);
      },
      sync: catchUp,
      end,
      async forget({ force = false }: { force?: boolean } = {}) {
        forgetting = true;
        try {
          await host.call("forget", { force });
        } catch (e) {
          forgetting = false;
          throw e;
        }
        await end();
      },
      [Symbol.asyncDispose]: end,
    },
  );
  const own: Connection = {
    begin: (mode) => begin(normal(mode)),
    end: (tx, commit) => host.call("end", { tx, commit }).finally(() => transactions--),
    query: async (text, args, tx) => resultOf(await own.run(build({ [isTemplate]: true, strings: [text], args, tagged: false }), tx), false),
    async run(built, tx) {
      const sent = call(built, false, tx) as Promise<RawResult>;
      return tx === undefined ? patiently(sent) : sent;
    },
    watch: (built, signal, read) => openWatch(built, { signal }, { read }),
  };
  Object.defineProperty(sql, connection, { value: own });
  Object.defineProperty(sql, "status", { get: () => status, enumerable: true });
  return sql as unknown as PgliteSql;
}

export default postgres;

/** How long a statement waits for a transaction before the client says what may be wrong. */
const WAITED_MS = 5000;

/** What a transaction's function returned, each query sent where it is a list of them. A query's own rows are an array too, and stay as they are. */
const settled = async (x: unknown): Promise<unknown> => (Array.isArray(x) ? Promise.all(x) : x);

type Scoped = (sql: TransactionSql) => unknown;
const rolledBack = () => generic("TRANSACTION_ROLLED_BACK", "The query was not sent, the transaction was rolled back with sql.rollback()");
/** A transaction's mode, its words alone. */
const normal = (mode: string) => mode.toLowerCase().replace(/[^a-z\s]/g, "").replace(/\s+/g, " ").trim();

/** The engine itself, where there is no other tab to share it with. */
function inProcess(engine: Engine): Host {
  // What it says first, it says before the client that hears it is whole.
  void Promise.resolve().then(() => engine.run("hello", {}, "")).catch(() => {});
  return { call: (op, args) => engine.run(op, args, ""), close: () => engine.close() };
}

// ---------------------------------------------------------------------------------------------
// Values.

type Typed = [field: [name: string, oid: number, element: number], text: Text];
const value = ([[, oid, element], text]: Typed): unknown => (text === null ? null : reader(oid, element)(text));
const values = (typed: Record<string, Typed>) => Object.fromEntries(Object.entries(typed).map(([n, v]) => [n, value(v)]));
const rowWrite = (c: RawChange): RowWrite => ({ table: c.table, kind: c.kind, key: values(c.key), ...(c.new && { values: values(c.new) }), ...(c.old && { previous: values(c.old) }) });

type RowReader = (row: Text[]) => any;

/** `asText`: the types left as Postgres's text. */
function rowReader({ fields }: RawResult, arrays = false, asText: readonly number[] = []): RowReader {
  const readers = fields.map(([, oid, element]) => (asText.includes(oid) ? (x: string) => x : reader(oid, element)));
  const read = (row: Text[]) => row.map((text, i) => (text === null ? null : readers[i]!(text)));
  return arrays ? read : (row) => Object.fromEntries(read(row).map((v, i) => [fields[i]![0], v]));
}

/** Rows as postgres.js gives them: an array, with what the statement did beside it. */
function resultOf(raw: RawResult, arrays: boolean, asText?: readonly number[]): any {
  const rows = raw.rows.map(rowReader(raw, arrays, asText));
  const columns = raw.fields.map(([name, type]) => ({ name, type }));
  for (const [key, value] of Object.entries({ count: raw.count, command: raw.command, columns })) Object.defineProperty(rows, key, { value, enumerable: false });
  return rows;
}

// ---------------------------------------------------------------------------------------------
// Queries.

/** Sends a query, which is built once it is known to go, and in the same turn. */
type Run = (built: () => Built, simple: boolean) => Promise<RawResult | RawResult[]>;
/** How a live query's rows are read, and, where they make one value, what makes it. */
interface Decode {
  read(raw: RawResult): RowReader;
  result?: ((rows: any[]) => unknown) | undefined;
}
const AS_THEY_ARE: Decode = { read: (raw) => rowReader(raw) };
type OpenWatch = (built: Built, options: AnyWatch, decode?: Decode) => Promise<Watch<any>>;
type AnyWatch = Pick<LiveQueryOptions<any, true>, "key" | "signal" | "onError"> & WatchHandlers<any, true>;

class Query extends Promise<any> implements Template {
  readonly [isTemplate] = true;
  readonly strings: readonly string[];
  readonly args: readonly unknown[];
  readonly tagged: boolean;
  readonly raw: Raw | undefined;
  readonly #run: Run;
  readonly #open: OpenWatch | undefined;
  readonly #settle: { resolve(x: unknown): void; reject(e: unknown): void };
  #sent = false;
  #simple = false;
  #arrays = false;

  constructor(strings: readonly string[], args: readonly unknown[], tagged: boolean, run: Run, open: OpenWatch | undefined, raw?: Raw) {
    let settle!: { resolve(x: unknown): void; reject(e: unknown): void };
    super((resolve, reject) => (settle = { resolve, reject }));
    this.#settle = settle;
    this.strings = strings;
    this.args = args;
    this.tagged = tagged;
    this.raw = raw;
    this.#run = run;
    this.#open = open;
  }

  // What `then` returns is a promise, and no query.
  static override get [Symbol.species]() {
    return Promise;
  }

  execute(): this {
    if (this.#sent) return this;
    this.#sent = true;
    // Built in the turn it was sent in, so that a row changed after is not what goes.
    const rows = (raw: RawResult) => resultOf(raw, this.#arrays, this.raw?.read);
    try {
      this.#run(() => build(this), this.#simple).then((raw) => this.#settle.resolve(Array.isArray(raw) ? raw.map(rows) : rows(raw)), this.#settle.reject);
    } catch (e) {
      this.#settle.reject(e);
    }
    return this;
  }

  override then(...args: any[]): Promise<any> {
    this.execute();
    return super.then(...(args as [any, any]));
  }
  override catch(f: any): Promise<any> {
    this.execute();
    return super.catch(f);
  }
  override finally(f: any): Promise<any> {
    this.execute();
    return super.finally(f);
  }

  simple(): this {
    this.#simple = true;
    return this;
  }
  values(): this {
    this.#arrays = true;
    return this;
  }
  join(items: readonly unknown[]): Query {
    return new Query(JOIN, [new Join(this, [...items].filter((x) => x !== false && x !== null && x !== undefined))], true, this.#run, this.#open);
  }

  [asked](): { client: OpenWatch | undefined; key: string } {
    let key: string;
    try {
      key = keyOf(build(this));
    } catch (e) {
      // A query that cannot be built says so where it is run.
      key = String(e);
    }
    return { client: this.#open, key };
  }

  /** Whether `open` is what makes it live: a transaction's query has nothing that does. */
  isOf(open: OpenWatch): boolean {
    return !this.#open || this.#open === open;
  }

  async watch(options: AnyWatch = {}): Promise<Watch<any>> {
    if (!this.#open) throw new TypeError("A live query does not start in a transaction, whose rows nobody else can see yet: start it on the client's own sql");
    if (this.#sent) throw new TypeError("This query has run: a live query starts from one that has not, as sql`…`.watch()");
    if (this.#arrays) throw new TypeError("A live query's rows are objects: a query with .values() cannot be watched");
    return this.#open(build(this), options);
  }

  async *changes(options: AnyWatch = {}): AsyncIterable<any> {
    await using live = await this.watch(options);
    yield* live;
  }
}

// ---------------------------------------------------------------------------------------------
// Live queries.

/** A query on the device, run again after each commit there and told apart from its last result by its rows. `data` is the list of them, or the one value they make. */
class Watch<R> {
  readonly #run: () => Promise<RawResult>;
  readonly #options: AnyWatch;
  readonly #leave: () => void;
  readonly #catchUp: (options?: SyncOptions) => Promise<void>;
  readonly #decode: Decode;
  readonly #readers = new Set<Reader<LiveBatch<R[], true>>>();
  status: LiveStatus = "connecting";
  data: any = [];
  initialData: any = [];
  #ids: string[] = [];
  #sigs: string[] = [];
  #columns = "";
  #failure: { e: unknown } | undefined;
  /** The run in flight, and whether something was committed since it began. */
  #running: Promise<void> | undefined;
  #stale = false;

  constructor(run: () => Promise<RawResult>, options: AnyWatch, leave: () => void, catchUp: (options?: SyncOptions) => Promise<void>, decode = AS_THEY_ARE) {
    this.#run = run;
    this.#decode = decode;
    this.#catchUp = catchUp;
    this.#options = options;
    this.#leave = leave;
  }

  async open(): Promise<void> {
    const { signal } = this.#options;
    try {
      signal?.throwIfAborted();
      const raw = await this.#run();
      signal?.throwIfAborted();
      this.#apply(raw);
    } catch (e) {
      this.#leave();
      throw e;
    }
    this.initialData = this.#decode.result ? this.data : Object.freeze([...this.data]);
    this.status = "live";
    signal?.addEventListener("abort", () => this.ended(undefined), { once: true });
    if (this.#stale) this.stale();
  }

  /** Something was committed. However many come while it runs, it runs once more. */
  stale(): void {
    this.#stale = true;
    if (this.status !== "live") return;
    void this.#again();
  }

  #again(): Promise<void> {
    return (this.#running ??= (async () => {
      try {
        while (this.#stale && this.status === "live") {
          this.#stale = false;
          const raw = await this.#run();
          if (this.status !== "live") return;
          const batch = this.#apply(raw);
          if (batch.events.length) this.#deliver(batch);
        }
      } catch (e) {
        this.ended({ e });
      } finally {
        this.#running = undefined;
      }
    })());
  }

  #apply(raw: RawResult): LiveBatch<R[], true> {
    const read = this.#decode.read(raw);
    const { result } = this.#decode;
    const key = this.#options.key as ((row: R) => unknown) | undefined;
    const old: R[] = this.data;
    const sigs = raw.rows.map((r) => JSON.stringify(r));
    // The server may have given a column another type, and the same text is then another value. A type of its own is read by its elements alone.
    const columns = JSON.stringify(raw.fields.map(([name, ...types]) => [name, ...types.map((oid) => Math.min(oid, 16384))]));
    const [oldIds, oldSigs] = [this.#ids, columns === this.#columns ? this.#sigs : this.#sigs.map(() => "")];
    this.#columns = columns;
    if (result) {
      const same = this.status === "live" && sigs.length === oldSigs.length && sigs.every((s, i) => s === oldSigs[i]);
      this.#sigs = sigs;
      if (!same) this.data = result(raw.rows.map(read));
      return { events: same ? [] : [{ kind: "changed", value: this.data, previous: old, txids: [] }], value: this.data, txids: [], resynced: false } as unknown as LiveBatch<R[], true>;
    }
    // A row whose text is as it was is the object it was, for whatever draws them.
    const kept = new Map(oldSigs.map((s, i) => [s, old[i]!]));
    const rows = raw.rows.map((r, i): R => kept.get(sigs[i]!) ?? read(r));
    const ids = key ? rows.map((r) => JSON.stringify(key(r), (_, v) => (typeof v === "bigint" ? `${v}n` : v)) ?? "") : sigs;
    const named = (row: R) => (key ? { key: key(row) } : {});
    const txids: string[] = [];
    const events = diff(oldIds, oldSigs, ids, sigs).map((e) =>
      e.kind === "removed"
        ? { kind: "removed", row: old[e.oldIndex]!, oldIndex: e.index, ...named(old[e.oldIndex]!), txids }
        : e.kind === "added"
          ? { kind: "added", row: rows[e.newIndex]!, newIndex: e.index, ...named(rows[e.newIndex]!), txids }
          : { kind: "changed", row: rows[e.newIndex]!, previous: old[e.oldIndex]!, oldIndex: e.from, newIndex: e.index, ...named(rows[e.newIndex]!), txids },
    ) as LiveBatch<R[], true>["events"];
    if (events.length || !old.length) this.data = rows;
    [this.#ids, this.#sigs] = [ids, sigs];
    return { events, value: this.data, txids, resynced: false };
  }

  #deliver(batch: LiveBatch<R[], true>): void {
    const { onAdded, onChanged, onRemoved, onValue } = this.#options as { [K in "onAdded" | "onChanged" | "onRemoved" | "onValue"]?: (x: any) => unknown };
    // What a handler throws ends the live query, as with a statement's error, and so does what its promise rejects with.
    const tell = (handler: ((x: any) => unknown) | undefined, x: unknown) => {
      if (handler && this.status === "live") void Promise.resolve(handler(x)).catch((e: unknown) => this.ended({ e }));
    };
    for (const r of this.#readers) r.push(batch);
    for (const e of batch.events) tell({ added: onAdded, changed: onChanged, removed: onRemoved }[e.kind], e);
    tell(onValue, batch.value);
  }

  ended(failure: { e: unknown } | undefined): void {
    if (this.status === "closed" || this.status === "error") return;
    this.status = failure ? "error" : "closed";
    this.#failure = failure;
    this.#leave();
    for (const r of this.#readers) r.end(failure);
    if (!failure) return;
    const { onError } = this.#options;
    if (onError) onError(failure.e);
    else if (!this.#readers.size) console.warn("A live query on the device ended:", failure.e);
  }

  async sync(options?: SyncOptions): Promise<void> {
    if (this.status === "live") await this.#catchUp(options);
    if (this.status === "live") {
      await this.#running;
      this.#stale = true;
      await this.#again();
    }
    if (this.#failure) throw this.#failure.e;
    if (this.status === "closed") throw new Error("The live query is closed");
  }

  async close(): Promise<void> {
    this.ended(undefined);
  }
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  batches(): AsyncIterable<LiveBatch<R[], true>> {
    return { [Symbol.asyncIterator]: () => this.#read() };
  }
  [Symbol.asyncIterator](): AsyncIterator<LiveEvent<R[], true>> {
    const batches = this.#read();
    let events: LiveEvent<R[], true>[] = [];
    return {
      async next() {
        while (!events.length) {
          const { value, done } = await batches.next();
          if (done) return { value: undefined, done: true };
          events = [...value.events];
        }
        return { value: events.shift()!, done: false };
      },
      return: () => batches.return!() as Promise<IteratorResult<LiveEvent<R[], true>>>,
    };
  }

  #read(): AsyncIterator<LiveBatch<R[], true>> {
    const reader = new Reader<LiveBatch<R[], true>>(() => this.#readers.delete(reader));
    this.#readers.add(reader);
    if (this.status !== "live") reader.end(this.#failure);
    return reader;
  }
}

/** One loop's place in a live query: what came since it last asked. */
class Reader<T> implements AsyncIterator<T> {
  readonly #queue: T[] = [];
  readonly #leave: () => void;
  #over: { failure: { e: unknown } | undefined } | undefined;
  #wake: (() => void) | undefined;
  constructor(leave: () => void) {
    this.#leave = leave;
  }
  push(value: T): void {
    this.#queue.push(value);
    this.#wake?.();
  }
  end(failure: { e: unknown } | undefined): void {
    this.#over ??= { failure };
    this.#wake?.();
  }
  async next(): Promise<IteratorResult<T>> {
    while (!this.#queue.length) {
      if (this.#over?.failure) throw this.#over.failure.e;
      if (this.#over) return { value: undefined, done: true };
      await new Promise<void>((wake) => (this.#wake = wake));
    }
    return { value: this.#queue.shift()!, done: false };
  }
  async return(): Promise<IteratorResult<T>> {
    this.#leave();
    this.end(undefined);
    return { value: undefined, done: true };
  }
}
