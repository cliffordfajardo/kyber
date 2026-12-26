// The one Postgres a device keeps for a user, and the loop that keeps it in step with the server. It runs in
// the worker of whichever tab was elected (worker.ts), or in the process itself where there are no
// tabs (Node). What every tab's `sql` sends it is an operation of `Engine.run`; what it has to say
// goes to all of them as an `EngineEvent`.
import type { Extension, PGlite, Results, Transaction } from "@electric-sql/pglite";
import { type Bound, ConnectionError, deferred, elementOf, type Field, PostgresError, serialize } from "./sql.ts";
import { CLEAR, deleteRows, dropOf, emptyTable, insertRows, STORE, plainer, tableOf, tablesOf, typesOf, waysOf } from "./store.ts";
import { type Answers, type Change, DEVICE, type Down, type Made, type Refusal, type Shape, SHAPE, type TableId, type TableShape, type Text, type Up, USER, type Write } from "./wire.ts";

/**
 * `live`: the device follows the server. `connecting`: it does not for now, and tries again by itself;
 * `error` says why, where there is more to it than a network that is not there. `error`: the server
 * turned it away, or it cannot hold the server's tables; it asks again, less often. `closed`: by `end()`.
 */
export interface SyncStatus {
  readonly status: "connecting" | "live" | "error" | "closed";
  /** Transactions made here that the server has not taken yet. */
  readonly unsent: number;
  readonly error: Error | undefined;
}

/** A value and how to read it, for the tab that will. */
type Typed = [field: Field, text: Text];
export interface RawChange {
  table: TableId;
  kind: Change["kind"];
  key: Record<string, Typed>;
  new?: Record<string, Typed>;
  old?: Record<string, Typed>;
}
interface RawRefused {
  seq: number;
  refusal: Refusal;
  changes: RawChange[];
}
interface RawConflict {
  table: TableId;
  key: Record<string, Typed>;
  columns: Record<string, { mine: Typed; theirs: Typed }>;
}

export interface RawResult {
  command: string;
  count: number;
  fields: Field[];
  rows: Text[][];
}

export type EngineEvent =
  | { event: "status"; status: SyncStatus }
  /** Something was committed here, by a tab or by the server. */
  | { event: "changed" }
  | { event: "refused"; refused: RawRefused }
  | { event: "conflict"; conflict: RawConflict }
  | { event: "forgotten" };

export interface Operations {
  /** `watch`: a live query's, which runs again after every commit, so it may not make one. `again`: asked of a worker that closed before it answered, so what it may have written is not written twice. */
  query: { text: string; params: Bound[]; simple: boolean; tx?: string; watch?: boolean; again?: boolean };
  begin: { mode: string };
  end: { tx: string; commit: boolean };
  sync: { timeout: number };
  heard: { seq: number };
  forget: { force: boolean };
  hello: {};
}

export interface EngineOptions {
  url: string;
  user: string;
  dataDir: string | undefined;
  extensions: Record<string, Extension>;
  credentials: "include" | "same-origin" | "omit" | undefined;
  /** How long a query waits, in milliseconds, on a device that has never been synced. */
  initialSyncTimeout: number;
  headers(): Promise<Record<string, string>>;
}

/** The server writes to a quiet connection every 15 seconds: this long without hearing it, the connection is gone. */
const SILENT_MS = 40_000;
/** It writes at once when it takes a device's write: this long after its answer without hearing it, the connection is gone too. */
const DEAF_MS = 5_000;
const RETRY_MIN_MS = 250;
const RETRY_MAX_MS = 10_000;
const WRITES_AT_ONCE = 100;
/** How long the first query waits for ids beyond the first rows. */
const FIRST_IDS_MS = 5000;
const BYTES_AT_ONCE = 1024 * 1024;
const ROWS_AT_ONCE = 5000;
/** A device keeps at least this many ids for each column that takes them from a sequence, and asks for up to twice as many. */
const IDS_KEPT = 100;

class HttpError extends Error {
  override name = "SyncError";
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

const text = { rowMode: "array", parsers: new Proxy({}, { get: () => (x: string) => x, has: () => true }) } as const;
const ended = () => new ConnectionError("CONNECTION_ENDED", "The client has ended");
const wait = (ms: number) => new Promise<void>((done) => setTimeout(done, ms));
const backoff = (attempt: number) => Math.min(RETRY_MAX_MS, RETRY_MIN_MS * 2 ** attempt) * (0.5 + Math.random() / 2);

interface Open {
  tx: Transaction;
  from: string;
  finish(commit: boolean): Promise<void>;
}

export class Engine {
  readonly #options: EngineOptions;
  readonly #emit: (event: EngineEvent) => void;
  #db!: PGlite;
  readonly #opened: Promise<void>;
  /** Resolves once the server's tables are here, from this connection or one long ago. */
  readonly #ready = deferred<void>();
  #id = "";
  #shape: Shape | undefined;
  #tag: string | undefined;
  /** Column types as this Postgres numbers them, by table. */
  #fields = new Map<TableId, Map<string, Field>>();
  #elements = new Map<number, number>();
  #status: SyncStatus = { status: "connecting", unsent: 0, error: undefined };
  readonly #open = new Map<string, Open>();
  /** The tabs that have gone, whose transactions may still be waiting to begin. */
  readonly #gone = new Set<string>();
  readonly #stop = new AbortController();
  #wake = deferred<void>();
  /** The requests in flight. */
  readonly #requests = new Set<AbortController>();
  /** When the stream was last heard, and the answered write it has yet to say anything after. */
  #heard = 0;
  #owed: { sent: number; answered: number } | undefined;

  /** The last write whose changes the stream has shown, the last the server said it has done with, and what waits on both. */
  #acked = 0;
  #settled = 0;
  readonly #marks = new Set<number>();
  readonly #waiting = new Set<{ seq: number; done(): void }>();
  #pushing: Promise<void> | undefined;
  #pushAgain = false;

  constructor(options: EngineOptions, emit: (event: EngineEvent) => void) {
    this.#options = options;
    this.#emit = emit;
    this.#ready.promise.catch(() => {});
    this.#opened = this.#start();
    this.#opened.catch((e) => {
      this.#ready.reject(e);
      this.#say({ status: "error", error: e as Error });
    });
  }

  async #start(): Promise<void> {
    const { PGlite } = await import("@electric-sql/pglite");
    const { dataDir, extensions, user } = this.#options;
    // Not relaxed: a write that has resolved is on the disk, whatever becomes of the tab.
    this.#db = await PGlite.create({ ...(dataDir === undefined ? {} : { dataDir }), extensions, relaxedDurability: false });
    await this.#db.exec(STORE);
    await this.#db.query("insert into kybersql.device (id, owner) values ($1, $2) on conflict do nothing", [crypto.randomUUID(), user]);
    const [device] = (await this.#db.query<{ id: string; owner: string; tag: string | null; shape: string | null }>("select id, owner, tag, shape from kybersql.device")).rows;
    // Before anything here can be read: with no network, no server is there to turn the wrong user away.
    if (device!.owner !== user) throw new ConnectionError("WRONG_USER", `The database at ${dataDir} holds another user's rows: give each user a dataDir of their own`);
    this.#id = device!.id;
    this.#db.onNotification((channel) => {
      if (channel !== "kybersql") return;
      this.#changed();
      void this.#count().catch(() => {});
      void this.#push();
    });
    await this.#db.exec("listen kybersql");
    if (device!.shape && device!.tag !== null) {
      await this.#know(JSON.parse(device!.shape) as Shape);
      this.#tag = device!.tag;
      this.#ready.resolve();
    }
    await this.#count();
    (globalThis as { addEventListener?: (type: string, f: () => void) => void }).addEventListener?.("online", this.#online);
    void this.#follow();
    void this.#push();
  }

  /** The network is back: what waits to try again does, and what was asked on the old one, which may never say it is gone, is asked again. */
  readonly #online = () => {
    for (const request of this.#requests) request.abort(new ConnectionError("CONNECTION_CLOSED", "The network came back, and what was asked before is asked again"));
    this.#retry();
  };

  /** Whatever waits to try again, tries now. */
  #retry(): void {
    this.#wake.resolve();
    this.#wake = deferred();
  }

  // -------------------------------------------------------------------------------------------
  // What the tabs ask.

  async run<O extends keyof Operations>(op: O, args: Operations[O], from: string): Promise<unknown> {
    await this.#opened;
    if (this.#stop.signal.aborted) throw ended();
    switch (op) {
      case "query":
        return this.#query(args as Operations["query"]);
      case "begin":
        return this.#begin((args as Operations["begin"]).mode, from);
      case "end": {
        const { tx, commit } = args as Operations["end"];
        return this.#transaction(tx).finish(commit);
      }
      case "sync":
        return this.#sync((args as Operations["sync"]).timeout);
      case "heard":
        return void (await this.#db.query("delete from kybersql.refused where seq = $1", [(args as Operations["heard"]).seq]));
      case "forget":
        return this.#forget((args as Operations["forget"]).force);
      case "hello":
        this.#emit({ event: "status", status: this.#status });
        await this.#tellRefused();
        return this.#status;
    }
    throw new TypeError(`There is no operation ${op}`);
  }

  /** A tab that has gone leaves its transactions, which would keep every other from the database. */
  async gone(from: string): Promise<void> {
    this.#gone.add(from);
    for (const open of [...this.#open.values()]) if (open.from === from) await open.finish(false).catch(() => {});
  }

  /** Waits for the tables, on a device that has none yet. */
  async #tables(): Promise<void> {
    const { initialSyncTimeout } = this.#options;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<never>((_, reject) => {
      if (this.#shape && this.#tag !== undefined) return;
      timer = setTimeout(() => {
        const { error } = this.#status;
        reject(new ConnectionError("CONNECT_TIMEOUT", `This device has never been synced, and could not reach ${this.#options.url} in ${initialSyncTimeout / 1000} s${error ? `: ${error.message}` : ""}`, error));
      }, initialSyncTimeout);
    });
    try {
      await Promise.race([this.#ready.promise, late]);
    } finally {
      clearTimeout(timer);
    }
  }

  #transaction(id: string): Open {
    const open = this.#open.get(id);
    if (!open) throw new ConnectionError("CONNECTION_CLOSED", "The transaction has ended, or the tab that ran the database closed");
    return open;
  }

  /** What a statement did, and what each did where the text holds several. */
  async #query({ text: statement, params, simple, tx, watch, again }: Operations["query"]): Promise<RawResult | RawResult[]> {
    const on = tx === undefined ? undefined : this.#transaction(tx);
    if (!on) await this.#tables();
    const db = on?.tx ?? this.#db;
    const send = async (db: PGlite | Transaction): Promise<Results[]> => {
      if (simple && !params.length) return db.exec(statement, text);
      // Each value by the type the statement gives it, which PGlite learns first and asks its serializers by.
      const serializers = new Proxy({}, { get: (_, oid) => (b: Bound) => b.text ?? serialize(b.value, Number(oid), (o) => this.#element(o)), has: () => true });
      const values = params.map((p) => (p.text === null ? null : p));
      return [await db.query(statement, values, { ...text, serializers, paramTypes: params.map((p) => p.oid) })];
    };
    try {
      const results = await (watch || again ? this.#db.transaction(async (tx) => (await tx.exec("set transaction read only"), send(tx))) : send(db));
      const raw: RawResult[] = [];
      for (const result of results) raw.push(await this.#result(result, db, !on));
      return raw.length === 1 ? raw[0]! : raw.length ? raw : { command: "", count: 0, fields: [], rows: [] };
    } catch (e) {
      const error = translated(e);
      // As Kyber's extension says it on the server.
      if (watch && (error as { code?: unknown }).code === "25006") error.message = `A live query cannot write: ${error.message}`;
      throw error;
    }
  }

  async #result(result: Results, db: PGlite | Transaction, committed: boolean): Promise<RawResult> {
    const command = (result as { command?: string }).command ?? "";
    // The outbox's trigger says when a synced table changes. A table of the app's own has none.
    if (committed && !/^(SELECT|SHOW|SET|EXPLAIN|)$/.test(command)) this.#changed();
    if (/^(CREATE|ALTER|DROP)/.test(command)) await this.#learnArrays(db);
    const fields = result.fields.map((f): Field => [f.name, f.dataTypeID, this.#element(f.dataTypeID)]);
    const rows = result.rows as unknown as Text[][];
    return { command, count: (result as { rowCount?: number }).rowCount ?? result.affectedRows ?? rows.length, fields, rows };
  }

  async #begin(mode: string, from: string): Promise<string> {
    await this.#tables();
    const id = crypto.randomUUID();
    const begun = deferred<string>();
    const ending = deferred<boolean>();
    const rollback = new Error("rollback");
    const over = this.#db.transaction(async (tx) => {
      // It waited for another transaction, and nobody is left to end this one.
      if (this.#gone.has(from) || this.#stop.signal.aborted) throw ended();
      if (mode) await tx.exec(`set transaction ${mode}`);
      this.#open.set(id, {
        tx,
        from,
        finish: async (commit) => {
          this.#open.delete(id);
          ending.resolve(commit);
          await over.catch((e) => {
            if (e !== rollback) throw translated(e);
          });
          if (commit) this.#changed();
        },
      });
      begun.resolve(id);
      if (!(await ending.promise)) throw rollback;
    });
    over.catch((e) => begun.reject(translated(e)));
    return begun.promise;
  }

  /** Whatever was made here before the call is on the server or refused, and whatever the server had before it is here. */
  async #sync(timeout: number): Promise<void> {
    const done = deferred<void>();
    // From the call: a device waiting for its first tables, or for a transaction to end, is late too.
    const late = new Promise<never>((_, reject) => done.promise.catch(reject));
    late.catch(() => {});
    const timer = setTimeout(() => {
      const { error } = this.#status;
      done.reject(new ConnectionError("SYNC_TIMEOUT", `The device did not sync within ${timeout} ms${error ? `: ${error.message}` : ""}`, error));
    }, timeout);
    const waiter = { seq: 0, done: done.resolve };
    try {
      await Promise.race([this.#ready.promise, late]);
      // A write of nothing goes the way of any other, after those made before it.
      const moved = this.#db.query<{ seq: number }>("update kybersql.device set seq = seq + 1 returning seq");
      moved.catch(() => {});
      const { rows } = await Promise.race([moved, late]);
      waiter.seq = Number(rows[0]!.seq);
      this.#marks.add(waiter.seq);
      this.#waiting.add(waiter);
      this.#retry();
      void this.#push();
      await done.promise;
    } finally {
      clearTimeout(timer);
      this.#waiting.delete(waiter);
      this.#marks.delete(waiter.seq);
    }
  }

  async #forget(force: boolean): Promise<void> {
    // Counted and cleared as one, so that a write made meanwhile is counted, or is refused with the tables gone.
    await this.#db.transaction(async (tx) => {
      const unsent = await this.#unsentIn(tx);
      if (unsent && !force) throw Object.assign(new Error(`${unsent} of this device's writes have not reached the server and would be lost. sql.forget({ force: true }) loses them`), { code: "UNSENT_WRITES" });
      await tx.exec(CLEAR);
      // A statement that already waits for this transaction to end would write where the next user reads.
      await tx.exec("set default_transaction_read_only = on");
    });
    await this.close();
    const { dataDir } = this.#options;
    const { indexedDB } = globalThis as { indexedDB?: { deleteDatabase(name: string): { onsuccess: unknown; onerror: unknown; onblocked: unknown } } };
    if (indexedDB && dataDir?.startsWith("idb://"))
      await new Promise<void>((done) => {
        const request = indexedDB.deleteDatabase(`/pglite/${dataDir.slice("idb://".length)}`);
        // Blocked, it goes once the last connection to it has closed; its tables are gone already.
        request.onsuccess = request.onerror = request.onblocked = () => done();
      });
    this.#emit({ event: "forgotten" });
  }

  async close(): Promise<void> {
    if (this.#stop.signal.aborted) return;
    this.#stop.abort();
    (globalThis as { removeEventListener?: (type: string, f: () => void) => void }).removeEventListener?.("online", this.#online);
    this.#online();
    this.#ready.reject(ended());
    await this.#opened.catch(() => {});
    for (const open of [...this.#open.values()]) await open.finish(false).catch(() => {});
    this.#say({ status: "closed", error: undefined });
    await this.#pushing;
    await this.#db?.close();
  }

  // -------------------------------------------------------------------------------------------
  // What the tabs hear.

  #changing = false;
  #changed(): void {
    if (this.#changing) return;
    this.#changing = true;
    queueMicrotask(() => {
      this.#changing = false;
      this.#emit({ event: "changed" });
    });
  }

  #say(next: Partial<SyncStatus>): void {
    const { status, unsent, error } = this.#status;
    const now = { status, unsent, error, ...next };
    if (now.status === status && now.unsent === unsent && now.error?.message === error?.message) return;
    this.#status = now;
    this.#emit({ event: "status", status: now });
  }

  async #unsentIn(db: PGlite | Transaction): Promise<number> {
    return (await db.query<{ n: number }>("select count(distinct seq)::int as n from kybersql.changes where seq > $1", [this.#settled])).rows[0]!.n;
  }

  async #count(): Promise<void> {
    this.#say({ unsent: await this.#unsentIn(this.#db) });
  }

  /** Every refusal no tab has been told of. One stays until a tab says it heard. */
  async #tellRefused(): Promise<void> {
    const { rows } = await this.#db.query<{ seq: number; refusal: Refusal; changes: Change[] }>("select seq, refusal, changes from kybersql.refused order by seq");
    for (const { seq, refusal, changes } of rows) this.#emit({ event: "refused", refused: { seq: Number(seq), refusal, changes: changes.map((c) => this.#raw(c)) } });
  }

  #typed(table: TableId, values: Record<string, Text>): Record<string, Typed> {
    const fields = this.#fields.get(table);
    return Object.fromEntries(Object.entries(values).map(([name, value]): [string, Typed] => [name, [fields?.get(name) ?? [name, 25, 0], value]]));
  }

  #raw(c: Change): RawChange {
    return { table: c.table, kind: c.kind, key: this.#typed(c.table, c.key), ...(c.new && { new: this.#typed(c.table, c.new) }), ...(c.old && { old: this.#typed(c.table, c.old) }) };
  }

  // -------------------------------------------------------------------------------------------
  // Down.

  async #follow(): Promise<void> {
    const { signal } = this.#stop;
    for (let attempt = 0; !signal.aborted; attempt++) {
      let live = 0;
      let refused = false;
      try {
        await this.#listen(() => (live = Date.now()));
        // The server ends a stream now and then, for its route to hear again who is asking. Where it is gone, the next says so.
      } catch (e) {
        if (signal.aborted) return;
        // A 4xx is the server's word on this request, a renewed session may change it. A Postgres error is this device's own.
        refused = (e instanceof HttpError && e.status < 500 && ![408, 425, 429].includes(e.status)) || e instanceof PostgresError;
        this.#say({ status: refused ? "error" : "connecting", error: e as Error });
        if (e instanceof PostgresError) this.#ready.reject(e);
      }
      if (live && Date.now() - live > RETRY_MAX_MS) attempt = 0;
      await Promise.race([wait(refused ? RETRY_MAX_MS : backoff(attempt)), this.#wake.promise]);
    }
  }

  /** What ends a request: its own time, the network's return, or the client's end. */
  #asking(): AbortController {
    const over = new AbortController();
    if (this.#stop.signal.aborted) over.abort();
    this.#requests.add(over);
    return over;
  }

  async #request(init: RequestInit): Promise<Response> {
    const { url, user, credentials } = this.#options;
    const response = await fetch(url, {
      ...init,
      headers: { ...(await this.#options.headers()), ...(init.headers as Record<string, string>), [DEVICE]: this.#id, [USER]: encodeURIComponent(user) },
      ...(credentials && { credentials }),
      cache: "no-store",
    });
    if (response.ok) return response;
    const said = await response.text().catch(() => "");
    let message = "";
    try {
      message = (JSON.parse(said) as { message?: string }).message ?? "";
    } catch {}
    throw new HttpError(response.status, `${url} answered ${response.status}${message && `: ${message}`}`);
  }

  /** One connection, for as long as it lasts. */
  async #listen(live: () => void): Promise<void> {
    const over = this.#asking();
    this.#heard = Date.now();
    this.#owed = undefined;
    let reading = true;
    const silence = setInterval(() => {
      if (!reading) return;
      const now = Date.now();
      const owed = this.#owed && this.#owed.sent > this.#heard && this.#acked < this.#settled;
      if (now - this.#heard > SILENT_MS || (owed && now - this.#owed!.answered > DEAF_MS)) over.abort(new ConnectionError("CONNECTION_CLOSED", "The server's connection went quiet"));
    }, 1000);
    try {
      const has = this.#tag !== undefined && this.#shape;
      const response = await this.#request({ headers: { accept: "text/event-stream", ...(has && { [SHAPE]: has.hash, "last-event-id": this.#tag! }) }, signal: over.signal });
      if (!response.headers.get("content-type")?.startsWith("text/event-stream")) throw new HttpError(406, `${this.#options.url} is not a route that syncTables() answers`);
      const reader = response.body!.pipeThrough(new TextDecoderStream() as unknown as ReadableWritablePair<string, Uint8Array>).getReader();
      let shape: Shape | undefined;
      let rest: string[] = [];
      for (let last = ""; ; ) {
        reading = true;
        const { value, done } = await reader.read();
        reading = false;
        if (done || over.signal.aborted) return;
        this.#heard = Date.now();
        // A large result comes in many pieces, joined once the one that ends it is in.
        rest.push(value);
        const ends = value.includes("\n\n") || (last === "\n" && value[0] === "\n");
        last = value.at(-1) ?? last;
        if (!ends) continue;
        const blocks = rest.join("").split("\n\n");
        rest = [blocks.pop()!];
        for (const block of blocks) {
          const [, event, data] = /^event: (.*)\ndata: ([^\n]*)$/.exec(block) ?? [];
          if (!event) continue;
          const body = JSON.parse(data!) as Down[keyof Down];
          if (event === "error") {
            const { code } = body as Down["error"];
            throw new Error(`The server's live query ended${code && ` with SQLSTATE ${code}`}`);
          }
          if (event === "shape") shape = body as Shape;
          else if (event === "rows") {
            await this.#receive(body as Down["rows"], shape ?? this.#shape!, true);
            shape = undefined;
          } else if (event === "changes") await this.#receive(body as Down["changes"], this.#shape!, false);
          else if (event === "ack") {
            this.#acked = Math.max(this.#acked, (body as Down["ack"]).seq);
            await this.#release();
            live();
            this.#say({ status: "live", error: undefined });
            void this.#push();
          }
        }
      }
    } finally {
      clearInterval(silence);
      this.#requests.delete(over);
      over.abort();
    }
  }

  /** Puts what the server sent beneath what is still to be sent. */
  async #receive({ put, gone, tag }: Down["changes"] | (Down["rows"] & { gone?: never[] }), shape: Shape, whole: boolean): Promise<void> {
    const fresh = shape !== this.#shape;
    const old = this.#shape;
    await this.#rebase(async (tx) => {
      if (fresh) {
        /** Whether it could be done. Where it could not, nothing of it was. */
        const attempt = async (...statements: string[]) => {
          await tx.exec("savepoint attempt");
          try {
            for (const s of statements) await tx.exec(s);
            await tx.exec("release attempt");
            return undefined;
          } catch (e) {
            await tx.exec("rollback to attempt; release attempt");
            return e;
          }
        };
        /** Makes the app's own, in whatever order they need each other, and says what cannot be yet. */
        const make = async (all: Made[]) => {
          let left = all;
          for (let n = -1; left.length && n !== left.length; ) {
            n = left.length;
            const still: Made[] = [];
            for (const made of left) {
              let failed: unknown = true;
              for (const way of waysOf(made)) if ((failed = await attempt(way)) === undefined) break;
              if (failed !== undefined) still.push(made);
            }
            left = still;
          }
          return left;
        };
        if (old) {
          for (const { drop } of [...old.made].reverse()) await attempt(drop);
          for (const statement of dropOf(old)) await tx.exec(statement);
        }
        await tx.query("select set_config('search_path', $1, false)", [shape.search_path]);
        for (const statement of typesOf(shape)) await tx.exec(statement).catch((e) => Promise.reject(this.#unmakeable(e)));
        // One that reads a table is made before the table is: a default may need it.
        await tx.exec("set local check_function_bodies = off");
        const later = await make(shape.made);
        if ((await attempt(...tablesOf(shape))) !== undefined) for (const statement of tablesOf((shape = plainer(shape)))) await tx.exec(statement).catch((e) => Promise.reject(this.#unmakeable(e)));
        await make(later);
        for (const statement of [...shape.also, ...shape.triggers]) await attempt(statement);
      }
      const rows = new Map<number, { keys: string[]; rows: Text[][] }>();
      const at = (table: string) => {
        let of = rows.get(Number(table));
        if (!of) rows.set(Number(table), (of = { keys: [], rows: [] }));
        return of;
      };
      for (const [table, key, row] of put) at(table).keys.push(key), at(table).rows.push(row);
      for (const [table, key] of gone ?? []) at(table).keys.push(key);
      // Every row that goes before any that comes: two rows may have swapped a unique value.
      if (whole) for (const t of fresh ? [] : shape.tables) await tx.exec(emptyTable(t));
      else for (const [i, { keys }] of rows) await tx.query(deleteRows(shape.tables[i]!), [JSON.stringify(keys)]);
      for (const [i, { rows: values }] of rows)
        for (let from = 0; from < values.length; from += ROWS_AT_ONCE) await tx.query(insertRows(shape.tables[i]!), [JSON.stringify(values.slice(from, from + ROWS_AT_ONCE))]);
      await tx.query("update kybersql.device set tag = $1, shape = $2", [tag, JSON.stringify(shape)]);
    }, fresh);
    if (fresh) await this.#know(shape);
    this.#tag = tag;
    // A row can be added from the first moment, one whose id is the server's too: they are asked for before anyone may.
    if (!old && (await this.#wanted())) void Promise.race([this.#push(), wait(FIRST_IDS_MS)]).then(() => this.#ready.resolve());
    else this.#ready.resolve();
    this.#changed();
  }

  /** Lets go of the writes the server has taken and shown, and wakes who waited for them. */
  async #release(): Promise<void> {
    const upTo = Math.min(this.#acked, this.#settled);
    const [held] = (await this.#db.query<{ held: boolean }>("select exists (select from kybersql.changes where seq <= $1) as held", [upTo])).rows;
    if (held!.held) {
      await this.#rebase((tx) => tx.query("delete from kybersql.changes where seq <= $1", [upTo]).then(() => {}));
      this.#changed();
    }
    await this.#count();
    for (const w of [...this.#waiting]) if (w.seq <= upTo) w.done();
  }

  /** `work` on the server's rows alone, in one transaction, and what is still to be sent over them again. */
  async #rebase(work: (tx: Transaction) => Promise<void>, fresh = false): Promise<void> {
    for (let dropped = 0; ; dropped++) {
      try {
        return await this.#db.transaction(async (tx) => {
          // No trigger fires, so nothing here is taken for a write of the user's, and no foreign key is checked: the server checked its own.
          await tx.exec("set local session_replication_role = replica");
          const [{ over }] = (await tx.query<{ over: boolean }>("select exists (select from kybersql.changes) or exists (select from kybersql.base) as over")).rows as [{ over: boolean }];
          if (over && !fresh) await tx.exec("select kybersql.restore()");
          await work(tx);
          if (over) await tx.exec("select kybersql.replay()");
        });
      } catch (e) {
        const { code, schema, table, constraint } = e as Record<string, string | undefined>;
        // The server's rows are what they are: a rule they break here, one it added as NOT VALID say, is not for this device to hold them to.
        if (dropped === 20 || !code?.startsWith("23") || !schema || !table || !constraint) throw translated(e);
        const t = tableOf({ schema, name: table } as TableShape);
        const name = `"${constraint.replaceAll('"', '""')}"`;
        await this.#db.exec(`alter table ${t} drop constraint if exists ${name}; drop index if exists "${schema.replaceAll('"', '""')}".${name}`);
      }
    }
  }

  #unmakeable(e: unknown): Error {
    const missing = /extension "([^"]+)" is not available/.exec((e as Error).message)?.[1];
    const error = translated(e) as PostgresError;
    if (missing) error.message = `The server's tables use the extension ${missing}, which this device has not been given: postgres(url, { pglite: { extensions: { ${missing} } } }), with PGlite's build of it`;
    return error;
  }

  async #know(shape: Shape): Promise<void> {
    await this.#db.query("select set_config('search_path', $1, false)", [shape.search_path]);
    // A zone of the server's own files may be none PGlite has.
    await this.#db.query("select set_config('TimeZone', $1, false)", [shape.time_zone]).catch(() => {});
    this.#shape = shape;
    await this.#learnArrays(this.#db);
    const { rows } = await this.#db.query<{ tab: string; col: string; oid: number }>(
      "select n.nspname || '.' || c.relname as tab, a.attname as col, a.atttypid::int as oid from pg_attribute a join pg_class c on c.oid = a.attrelid join pg_namespace n on n.oid = c.relnamespace join kybersql.tables t on t.id = n.nspname || '.' || c.relname where a.attnum > 0 and not a.attisdropped",
    );
    this.#fields = new Map(shape.tables.map((t) => [t.id, new Map()]));
    for (const { tab, col, oid } of rows) this.#fields.get(tab)?.set(col, [col, oid, this.#element(oid)]);
  }

  async #learnArrays(db: Pick<PGlite, "query"> | Transaction): Promise<void> {
    const { rows } = await db.query<{ oid: number; element: number }>("select oid::int, typelem::int as element from pg_type where typcategory = 'A' and typelem <> 0 and oid >= 16384").catch(() => ({ rows: [] }));
    this.#elements = new Map(rows.map((r) => [r.oid, r.element]));
  }

  #element(oid: number): number {
    return elementOf(oid) || (this.#elements.get(oid) ?? 0);
  }

  // -------------------------------------------------------------------------------------------
  // Up.

  /** Sends what is to be sent, one request at a time, until there is nothing more. */
  #push(): Promise<void> {
    this.#pushAgain = true;
    return (this.#pushing ??= (async () => {
      const { signal } = this.#stop;
      for (let attempt = 0; this.#pushAgain && !signal.aborted; ) {
        this.#pushAgain = false;
        try {
          await this.#count();
          if (await this.#send()) this.#pushAgain = true;
          attempt = 0;
        } catch (e) {
          if (signal.aborted) break;
          this.#pushAgain = true;
          const refused = e instanceof HttpError && e.status < 500 && ![408, 425, 429].includes(e.status);
          if (refused) this.#say({ status: "error", error: e as Error });
          else this.#say({ error: e as Error });
          await Promise.race([wait(refused ? RETRY_MAX_MS : backoff(attempt++)), this.#wake.promise]);
        }
      }
    })()
      .catch(() => {})
      .finally(() => (this.#pushing = undefined)));
  }

  /** One request's worth of the outbox. Whether there may be more. */
  async #send(most = WRITES_AT_ONCE): Promise<boolean> {
    const [writes, ids] = [await this.#unsent(most), await this.#wanted()];
    if (!writes.length && !ids) return false;
    let answers: Answers;
    const sent = Date.now();
    const over = this.#asking();
    // Sent again, it is still made once.
    const late = setTimeout(() => over.abort(new ConnectionError("CONNECTION_CLOSED", "The server did not answer")), SILENT_MS);
    try {
      const body = JSON.stringify({ writes, ...(ids && { ids }) } satisfies Up);
      answers = (await (await this.#request({ method: "POST", headers: { "content-type": "application/json" }, body, signal: over.signal })).json()) as Answers;
    } catch (e) {
      if (!(e instanceof HttpError) || e.status !== 413 || !writes.length) throw e;
      if (writes.length > 1) return this.#send(Math.floor(writes.length / 2));
      // It will be no smaller next time, and would keep every later write behind it.
      answers = { seq: writes[0]!.seq, answers: [{ seq: writes[0]!.seq, refused: { code: "54000", message: "it is larger than the server takes" } }] };
    } finally {
      clearTimeout(late);
      this.#requests.delete(over);
    }
    const byId = new Map(writes.map((w) => [w.seq, w]));
    for (const { seq, refused, conflicts } of answers.answers) {
      const write = byId.get(seq);
      if (!write) continue;
      if (refused)
        await this.#rebase(async (tx) => {
          await tx.query("insert into kybersql.refused values ($1, $2::text::jsonb, $3::text::jsonb) on conflict do nothing", [seq, JSON.stringify(refused), JSON.stringify(write.changes)]);
          await tx.query("delete from kybersql.changes where seq = $1", [seq]);
        });
      for (const c of conflicts ?? []) {
        // Every value the transaction gave the row, the last of each column's: it may have written it more than once.
        const mine = Object.assign({}, ...write.changes.filter((x) => x.table === c.table && JSON.stringify(x.key) === JSON.stringify(c.key)).map((x) => x.new));
        const own = this.#typed(c.table, Object.fromEntries(Object.keys(c.columns).map((n) => [n, mine[n] ?? null])));
        const theirs = this.#typed(c.table, c.columns);
        this.#emit({ event: "conflict", conflict: { table: c.table, key: this.#typed(c.table, c.key), columns: Object.fromEntries(Object.keys(c.columns).map((n) => [n, { mine: own[n]!, theirs: theirs[n]! }])) } });
      }
    }
    if (answers.answers.some((a) => a.refused)) {
      this.#changed();
      await this.#tellRefused();
    }
    // Only now: the stream may already have shown these, and lets go of whatever is settled.
    this.#settled = Math.max(this.#settled, answers.seq);
    // One still owed stays: a device that writes all the time is no less deaf.
    if (writes.length && !(this.#owed && this.#owed.sent > this.#heard)) this.#owed = { sent, answered: Date.now() };
    for (const [table, columns] of Object.entries(answers.ids ?? {}))
      for (const [column, values] of Object.entries(columns))
        await this.#db.query("insert into kybersql.ids (tab, col, id) select $1, $2, v from jsonb_array_elements_text($3::text::jsonb) v", [table, column, JSON.stringify(values)]);
    await this.#release();
    if (this.#status.status === "live") this.#say({ error: undefined });
    if (answers.retry) throw new Error(`The server could not take a write for now (SQLSTATE ${answers.retry})`);
    return true;
  }

  async #unsent(most: number): Promise<Write[]> {
    // Taken first: every write made before one of these is then among the rows read next, and none is passed over.
    const marks = [...this.#marks];
    const { rows } = await this.#db.query<{ seq: string; changes: string }>(
      `select seq::text,
         json_agg(json_build_object('table', tab, 'kind', kind, 'key', key, 'new', case when kind <> 'delete' then coalesce(asked, new) end, 'old', case when asked is null or old is null then old else (select coalesce(jsonb_object_agg(e.key, e.value), '{}') from jsonb_each(old) e where asked ? e.key) end, 'needs', needs) order by id)::text as changes
       from kybersql.changes where seq > $1 and not cascaded group by seq order by kybersql.changes.seq limit $2`,
      [this.#settled, most],
    );
    const writes: Write[] = [];
    let bytes = 0;
    for (const { seq, changes } of rows) {
      if (writes.length && (bytes += changes.length) > BYTES_AT_ONCE) return writes;
      const made = (JSON.parse(changes) as object[]).map((c) => Object.fromEntries(Object.entries(c).filter(([, v]) => v !== null)) as unknown as Change);
      writes.push({ seq: Number(seq), changes: made });
    }
    // One asked for since goes with the writes made before it, once those all fit.
    if (rows.length < most) for (const seq of marks) if (seq > this.#settled) writes.push({ seq, changes: [] });
    return writes.sort((a, b) => a.seq - b.seq);
  }

  /** The ids to ask for, where a column that takes them from a sequence is running low. */
  async #wanted(): Promise<Up["ids"]> {
    const columns = this.#shape?.tables.flatMap((t) => t.columns.filter((c) => c.ids).map((c) => [t.id, c.name] as const)) ?? [];
    if (!columns.length) return undefined;
    const { rows } = await this.#db.query<{ tab: string; col: string; n: number }>("select tab, col, count(*)::int as n from kybersql.ids group by 1, 2");
    const wanted: NonNullable<Up["ids"]> = {};
    for (const [table, column] of columns) {
      const n = rows.find((r) => r.tab === table && r.col === column)?.n ?? 0;
      if (n < IDS_KEPT) (wanted[table] ??= {})[column] = 2 * IDS_KEPT - n;
    }
    return Object.keys(wanted).length ? wanted : undefined;
  }
}

/** Why something that is on the server may not be here. */
function absent(code: string, message: string): string {
  if (code === "42P01" && /^relation .* does not exist$/.test(message)) return " on this device: syncTables() names the tables and views a browser has, { tables }";
  if (code === "42883" && /^function .* does not exist$/.test(message)) return " on this device: syncTables() names the functions of yours a browser has, { functions }";
  return "";
}

/** What PGlite reports, under postgres.js's names. */
function translated(e: unknown): Error {
  const { code, message, severity, detail, hint, position, schema, table, column, constraint } = e as Record<string, string | undefined>;
  // Checked before it runs anything.
  if (/^PGlite is clos/.test(message ?? "")) return ended();
  if (e instanceof PostgresError || typeof code !== "string" || !/^[0-9A-Z]{5}$/.test(code)) return e as Error;
  const fields = { message: `${message!}${absent(code, message!)}`, code, severity, detail, hint, position, schema_name: schema, table_name: table, column_name: column, constraint_name: constraint };
  return new PostgresError(Object.fromEntries(Object.entries(fields).filter(([, v]) => v !== undefined)) as typeof fields);
}
