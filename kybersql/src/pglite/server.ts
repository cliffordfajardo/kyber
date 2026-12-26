// `kybersql/pglite/server`: the server's half of a Postgres in the browser (`kybersql/pglite`), one function on one route.
//
//   const handler = (req: Request) => syncTables(req, { client: sql.as(identity), user: user.id, tables: { todos: { writable: ["title", "done"] } } });
//   export { handler as GET, handler as POST };
//
// A GET streams the tables' rows as the user may read them, then every commit's changes. A POST runs
// the device's writes as the user, each of its transactions as one here, once.
//
// Down, the tables are one live query, a UNION ALL of them, so a commit reaches a device whole however
// many tables it touched, and one user's devices share one live query. Up, a write is rows and never SQL.
// kybersql.devices holds the last write taken from each device and moves in the write's own transaction,
// so a write sent twice is seen. The stream watches that row too: when it moves, `live.sync()` says every
// change the write made has been sent, and the device is told it can let its own copy of the write go.
import { createHash } from "node:crypto";
import { type AdaptedQuery, intern } from "../adapted.ts";
import type { ServeClient } from "../asked.ts";
import type { Sql, TransactionSql } from "../compat.ts";
import { type Deadline, type LiveBatch, type LiveQuery, type RowEvent, tap } from "../live.ts";
import type { NodeResponse } from "../serve.ts";
import { unref } from "../timers.ts";
import { quote, renumbered, type Served, served, type ServedTable, type Synced } from "./shape.ts";
import { createTable, literal } from "./store.ts";
import { type Answer, type Answers, type Change, DEVICE, type Down, type Refusal, SHAPE, STREAM, type Text, type Up, USER, type Write, WRITES } from "./wire.ts";

export type { Synced, SyncedTable } from "./shape.ts";

export interface SyncTablesOptions {
  /** `sql.as(identity)`, as whom every read and write runs, or `sql` itself where no table has row-level security. */
  client: ServeClient;
  /**
   * Whom the request is of, from its session, as the browser names them in `postgres(url, { pglite: { user } })`. A device
   * that holds another's rows is turned away, so what one user wrote offline never goes out as the next.
   */
  user: string;
  /**
   * The tables a device holds, to read: `["todos"]`. What a user may write of one is said with it:
   * `{ todos: { writable: ["title", "done"], deletable: true } }`. A view on them is named beside them.
   */
  tables: Synced;
  /**
   * The functions of yours a device has too, by name. Triggers whose function is named run there, before the server's do.
   * What one says is then every user's to read.
   */
  functions?: readonly string[];
  /**
   * What becomes of a write to a column that changed since the device read it. `overwrite`, the
   * default: the last to reach the server wins, and the device's `onConflict` hears what it replaced.
   * `refuse`: its whole transaction is refused, and undone on the device. Columns the write did not
   * touch are never a conflict.
   */
  conflict?: "overwrite" | "refuse";
  /** Sends at most one change per this many milliseconds, each the net of every commit since the last. */
  throttle?: number;
  /** When the stream ends, as for `watch()`: a JWT's `exp` as it is. A device asks again by itself, every quarter of an hour without it. */
  expiresAt?: Deadline;
  /** Hears why a stream ended after it began, or why a Node request failed. Without it, the process is warned. */
  onError?: (error: unknown) => void;
}

type NodeIncoming = NonNullable<NodeResponse["req"]> & AsyncIterable<Uint8Array> & { body?: unknown };

const BEAT_MS = 15_000;
/** What a device may leave unread beyond one whole result. One further behind is let go, and reads the whole when it connects again. */
const BEHIND_BYTES = 1024 * 1024;
const BODY_BYTES = 16 * 1024 * 1024;
const IDS_AT_ONCE = 1000;
/** How many a device may have that it has not used. */
const IDS_HELD = 10_000;
const SSE = { "content-type": "text/event-stream", "cache-control": "no-cache, no-transform", "x-accel-buffering": "no" };
const JSON_TYPE = { "content-type": "application/json", "cache-control": "no-store" };

/** An answer other than 200, for a request that is wrong rather than a server that failed. */
class Refused extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

interface Asked {
  method: string;
  header(name: string): string | undefined;
  body(): Promise<unknown>;
}

/** Whom a request is from. */
interface Device {
  id: string;
  owner: string;
}

/**
 * Answers a device's request: a GET with the tables' rows and every change to them, a POST with what
 * became of its writes. Takes a fetch `Request`, answered by the `Response` this returns, or Node's
 * `ServerResponse`.
 */
export function syncTables(to: Request, options: SyncTablesOptions): Promise<Response>;
export function syncTables(to: NodeResponse, options: SyncTablesOptions): Promise<void>;
export async function syncTables(to: Request | NodeResponse, options: SyncTablesOptions): Promise<Response | void> {
  const { client, tables } = options;
  if (typeof client !== "function") throw new TypeError("syncTables() takes the client of a user: syncTables(req, { client: sql.as({ role, settings }), user, tables })");
  if (typeof options.user !== "string" || !options.user) throw new TypeError("syncTables() takes the user the request is of: syncTables(req, { client, user: session.userId, tables })");
  const { conflict = "overwrite" } = options;
  if (conflict !== "overwrite" && conflict !== "refuse") throw new TypeError('conflict is "overwrite" or "refuse"');
  const user = client as Sql;
  // The client it was made from, which keeps kybersql.devices.
  const root = user.as({});

  if ("writeHead" in to) {
    const req = to.req as NodeIncoming;
    const outlet = nodeOutlet(to);
    try {
      const asked: Asked = {
        method: req.method ?? "GET",
        header: (name) => (typeof req.headers[name] === "string" ? req.headers[name] : undefined),
        body: () => (req.body === undefined ? read(req) : Promise.resolve(req.body)),
      };
      const answer = await handle(asked, root, user, options, () => outlet);
      if (answer) to.writeHead(answer.status, JSON_TYPE), to.write(new TextEncoder().encode(answer.body)), to.end();
    } catch (e) {
      // Nobody is there to throw to.
      tell(e, options);
      if (!to.headersSent) to.writeHead(500, {});
      to.end();
    }
    return;
  }
  let body: ReadableStream<Uint8Array> | undefined;
  const asked: Asked = { method: to.method, header: (name) => to.headers.get(name) ?? undefined, body: () => read(to.body ?? []) };
  const answer = await handle(asked, root, user, options, () => {
    const [outlet, stream] = fetchOutlet(to.signal);
    body = stream;
    return outlet;
  });
  return answer ? new Response(answer.body, { status: answer.status, headers: JSON_TYPE }) : new Response(body, { headers: SSE });
}

function decoded(header: string): string {
  try {
    return decodeURIComponent(header);
  } catch {
    throw new Refused(400, `The ${USER} header is not URL encoded`);
  }
}

/** The answer to a POST, or to a request turned away; nothing for a stream, which has begun. */
async function handle(asked: Asked, root: Sql, user: Sql, options: SyncTablesOptions, open: () => Outlet): Promise<{ status: number; body: string } | undefined> {
  try {
    if (asked.method !== "GET" && asked.method !== "POST") throw new Refused(405, "A device reads with GET and writes with POST");
    const device = { id: asked.header(DEVICE) ?? "", owner: decoded(asked.header(USER) ?? "") };
    if (!/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(device.id)) throw new Refused(400, "This route answers postgres(url) from kybersql/pglite");
    if (!device.owner) throw new Refused(403, "This device names no user: postgres(url, { pglite: { user } })");
    if (device.owner !== options.user) throw new Refused(403, "This device holds another user's rows: postgres(url, { pglite: { user } }) and syncTables() name different users");
    if (asked.method === "POST") {
      const up = await asked.body();
      if (!isUp(up)) throw new Refused(400, "A POST carries a device's writes, each a number and its changes");
      if (up.writes.length > WRITES) throw new Refused(413, `A device sends at most ${WRITES} writes at once`);
      return { status: 200, body: JSON.stringify(await take(root, user, device, up, options)) };
    }
    await stream(root, user, device, asked.header(SHAPE), asked.header("last-event-id"), options, open);
    return undefined;
  } catch (e) {
    if (e instanceof Refused) return { status: e.status, body: JSON.stringify({ message: e.message }) };
    throw e;
  }
}

async function read(body: AsyncIterable<Uint8Array> | Iterable<Uint8Array>): Promise<unknown> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of body) {
    if ((size += chunk.byteLength) > BODY_BYTES) throw new Refused(413, `A device sends at most ${BODY_BYTES} bytes at once`);
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new Refused(400, "The body is not JSON");
  }
}

// ---------------------------------------------------------------------------------------------
// The devices.

const LEDGER = `create schema if not exists kybersql;
create table if not exists kybersql.devices (
  id uuid primary key,
  owner text not null,
  seq bigint not null default 0,
  answers jsonb not null default '[]',
  ids jsonb not null default '{}',
  seen timestamptz not null default now()
);
create index if not exists devices_owner on kybersql.devices (owner);`;

/** The clients whose database is known to have the table. */
const ledgers = new WeakMap<object, Promise<void>>();

function ledger(root: Sql): Promise<void> {
  // Every client made of one shares its options.
  const key = root.options;
  let made = ledgers.get(key);
  if (!made) {
    const exists = async () => (await root.unsafe("select 1 from pg_class where oid = to_regclass('kybersql.devices')")).length > 0;
    made = (async () => {
      if (await exists()) return;
      try {
        await root.unsafe(LEDGER).simple();
      } catch (e) {
        // Another process made it in the same moment.
        if (await exists()) return;
        throw Object.assign(new Error(`syncTables() keeps the last write taken from each device in kybersql.devices, which this client's role could not make. Run this as a role that can, and grant this one its use:\n\n${LEDGER}\n`, { cause: e }), {
          code: (e as { code?: string }).code,
        });
      }
    })();
    ledgers.set(key, made);
    made.catch(() => ledgers.delete(key));
  }
  return made;
}

/** How many devices a user may have. One forgotten is new again when it returns: only a write it sent and never heard of could then be made twice. */
const DEVICES = 1000;
const FORGET = `delete from kybersql.devices where id in (select id from kybersql.devices where owner = $1 and id <> $2 order by seen desc, id offset ${DEVICES - 1})`;

/** The last write taken from a device, which is known from here on. */
async function register(root: Sql, device: Device): Promise<number> {
  const added = await root.unsafe("insert into kybersql.devices (id, owner) values ($1, $2) on conflict (id) do nothing returning 1", [device.id, device.owner]);
  if (added.length) return await root.unsafe(FORGET, [device.owner, device.id]), 0;
  const [row] = (await root.unsafe("select owner, seq::text from kybersql.devices where id = $1", [device.id]).values()) as unknown as string[][];
  if (row && row[0] !== device.owner) throw new Refused(403, "This device holds another user's rows");
  return Number(row?.[1] ?? 0);
}

// ---------------------------------------------------------------------------------------------
// Down.

const SHARED = {};
const ROWS = (r: string[]) => `${r[0]}${r[1]}`;

/** The tables as one query: each row its table's place, its key and its values, all as text. */
function union({ tables }: Served): AdaptedQuery {
  const params: unknown[] = [];
  const text = tables
    .map((t, i) => {
      const key = t.key.map((k) => `t.${quote(k)}::text`).join(", ");
      const row = t.columns.map((c) => `t.${quote(c.name)}::text`).join(", ");
      const from = renumbered(t.from.text, params.length);
      params.push(...t.from.params);
      return `select '${i}'::text, array[${key}]::text, to_jsonb(array[${row}])::text from ${from} t`;
    })
    .join("\nunion all ");
  return { "~kybersql": { version: 1, text, params, rows: "array", raw: { read: [25] }, share: intern([SHARED], text) } };
}

/**
 * Names a result whichever order its rows came in, and moves with each change without reading the
 * rest: the sum of its rows' hashes.
 */
class Tag {
  #sum = 0n;
  static #of(row: readonly string[]): bigint {
    return BigInt(`0x${createHash("sha256").update(row.join("\0")).digest("hex")}`);
  }
  add(row: readonly string[]): void {
    this.#sum = BigInt.asUintN(256, this.#sum + Tag.#of(row));
  }
  delete(row: readonly string[]): void {
    this.#sum = BigInt.asUintN(256, this.#sum - Tag.#of(row));
  }
  toString(): string {
    return this.#sum.toString(36);
  }
}

const put = ([table, key, row]: string[]) => `["${table}",${JSON.stringify(key)},${row}]`;
const gone = ([table, key]: string[]) => `["${table}",${JSON.stringify(key)}]`;

/** Streams the tables to a device until it goes. */
async function stream(root: Sql, user: Sql, device: Device, has: string | undefined, have: string | undefined, options: SyncTablesOptions, open: () => Outlet): Promise<void> {
  await ledger(root);
  const [seq, from] = await Promise.all([register(root, device), served(user, options.tables, options.functions)]);
  const shape = await from.shape();

  const outlet = open();
  let live: LiveQuery<string[][]> | undefined;
  let receipt: LiveQuery<{ seq: string }[]> | undefined;
  let beat: NodeJS.Timeout | undefined;
  let over: NodeJS.Timeout | undefined;
  let done = false;
  let size = 0;
  const leave = () => {
    if (done) return;
    done = true;
    clearInterval(beat);
    clearTimeout(over);
    void live?.close();
    void receipt?.close();
  };
  const send = <E extends keyof Down>(event: E, data: Down[E] | string) => {
    if (done) return;
    if (outlet.queued() > BEHIND_BYTES + size) return leave(), outlet.end();
    outlet.write(`event: ${event}\ndata: ${typeof data === "string" ? data : JSON.stringify(data)}\n\n`);
  };
  const fail = (error: unknown, quietly = false) => {
    if (done) return;
    if (!quietly) {
      const code = (error as { code?: unknown } | null)?.code;
      send("error", { code: typeof code === "string" ? code : "" });
      tell(error, options);
    }
    leave();
    outlet.end();
  };
  outlet.closed(leave);

  const tag = new Tag();
  let ready = false;
  const changed = ({ events }: LiveBatch<unknown>) => {
    if (!ready) return;
    /** Each row the batch touched, as it left it: a row that came and went is gone. */
    const net = new Map<string, { row: string[]; here: boolean }>();
    for (const e of events as unknown as RowEvent<string[]>[]) {
      if (e.kind !== "added") tag.delete(e.kind === "removed" ? e.row : e.previous);
      if (e.kind !== "removed") tag.add(e.row);
      net.set(ROWS(e.row), { row: e.row, here: e.kind !== "removed" });
    }
    const all = [...net.values()];
    send("changes", `{"put":[${all.filter((n) => n.here).map((n) => put(n.row))}],"gone":[${all.filter((n) => !n.here).map((n) => gone(n.row))}],"tag":"${tag}"}`);
  };

  try {
    // The receipt before the rows: whatever it says has been taken, the rows then hold.
    let taken = seq;
    let told = -1;
    let telling = false;
    const tellTaken = async () => {
      if (telling || !ready) return;
      telling = true;
      try {
        while (!done && told < taken) {
          const upTo = taken;
          await live!.sync();
          send("ack", { seq: (told = upTo) });
        }
      } catch (e) {
        fail(e);
      } finally {
        telling = false;
      }
    };
    receipt = (await root.unsafe("select seq::text as seq from kybersql.devices where id = $1", [device.id]).watch({
      onValue: (rows: { seq: string }[]) => {
        taken = Number(rows[0]?.seq ?? taken);
        // At once, however long the rows take: a device whose write was taken and that hears nothing knows this connection is gone.
        if (ready && !done) outlet.write(":\n\n");
        void tellTaken();
      },
      onError: fail,
    } as never)) as unknown as LiveQuery<{ seq: string }[]>;
    taken = Number(receipt.data[0]?.seq ?? seq);
    const first = taken;

    live = (await user.watch(union(from), {
      key: ROWS,
      ...(options.throttle === undefined ? {} : { throttle: options.throttle }),
      ...(options.expiresAt === undefined ? {} : { expiresAt: options.expiresAt }),
      [tap]: { batch: changed, ended: fail },
    } as never)) as unknown as LiveQuery<string[][]>;
    if (done) return void live.close(), void receipt.close();

    for (const row of live.data) tag.add(row);
    if (has !== shape.hash) {
      const text = JSON.stringify(shape);
      size = text.length;
      send("shape", text);
    }
    if (has === shape.hash && have === String(tag)) send("same", {});
    else {
      const rows = `{"put":[${live.data.map(put).join(",")}],"tag":"${tag}"}`;
      size += rows.length;
      send("rows", rows);
    }
    ready = true;
    send("ack", { seq: (told = first) });
    void tellTaken();
    beat = unref(setInterval(() => outlet.write(":\n\n"), BEAT_MS));
    // Not all at once, where all came at once.
    over = unref(setTimeout(() => (leave(), outlet.end()), STREAM.ms * (0.8 + Math.random() / 5)));
  } catch (e) {
    leave();
    outlet.end();
    throw e;
  }
}

// ---------------------------------------------------------------------------------------------
// Up.

/** Why a write is refused, where it is this module that refuses it. */
class Refusing extends Error {
  readonly refusal: Refusal;
  constructor(code: string, message: string, table?: string, column?: string) {
    super(message);
    this.refusal = { code, message, ...(table === undefined ? {} : { table }), ...(column === undefined ? {} : { column }) };
  }
}

const WHY: Record<string, string> = {
  "23502": "a column that must have a value has none",
  "23503": "a row it refers to is not there, or a row still refers to it",
  "23505": "another row already has that value",
  "23514": "a check on the table fails",
  "42501": "you may not write that",
};

/** What Postgres refused, less its words, which can quote a row the user may not read; a function's own `raise exception` is the app speaking. */
function refusalOf(e: unknown, tables: ReadonlyMap<string, ServedTable>): Refusal | undefined {
  if (e instanceof Refusing) return e.refusal;
  const { code, message, schema_name, table_name, column_name, constraint_name } = e as Record<string, string | undefined>;
  if (typeof code !== "string" || !/^[0-9A-Z]{5}$/.test(code)) return undefined;
  // Nor its names, where they are of what this user is not sent.
  const table = tables.get(`${schema_name}.${table_name}`);
  return {
    code,
    message: code === "P0001" ? message! : (WHY[code] ?? `the server refused it with SQLSTATE ${code}`),
    ...(table && table_name && { table: table_name }),
    ...(column_name && table?.types.has(column_name) && { column: column_name }),
    ...(constraint_name && table && !table.hidden.has(constraint_name) && { constraint: constraint_name }),
  };
}

/** A failure that is the moment's and not the write's: a lost connection, a deadlock, a lock or a server gone for now, something run out of. */
const passing = (e: unknown): string | undefined => {
  if (e instanceof Refusing) return undefined;
  const code = String((e as { code?: unknown }).code ?? "");
  if ((e as Error).name === "ConnectionError" || /^(CONNECT|E[A-Z]+$)/.test(code)) return "08006";
  return /^(08|40|53|57|58|55P03|XX)/.test(code) ? code : undefined;
};

const isObject = (x: unknown): x is Record<string, unknown> => typeof x === "object" && x !== null && !Array.isArray(x);
const isRow = (x: unknown) => isObject(x) && Object.values(x).every((v) => v === null || typeof v === "string");
const isCount = (x: unknown) => Number.isSafeInteger(x) && (x as number) > 0;
/** Whether a request's parts are what they should be, before any is acted on. What they say is checked where each is made. */
const isChange = (c: unknown) => isObject(c) && typeof c.table === "string" && typeof c.kind === "string" && isRow(c.key) && [c.new, c.old].every((row) => row === undefined || isRow(row)) && (c.needs === undefined || isCount(c.needs));
const isWrite = (w: unknown) => isObject(w) && isCount(w.seq) && Array.isArray(w.changes) && w.changes.every(isChange);
const isUp = (up: unknown): up is Up => isObject(up) && Array.isArray(up.writes) && up.writes.every(isWrite) && (up.ids === undefined || (isObject(up.ids) && Object.values(up.ids).every((of) => isObject(of) && Object.values(of).every(isCount))));

/** Runs a device's writes in order, each once, and says what became of them. */
async function take(root: Sql, user: Sql, device: Device, up: Up, options: SyncTablesOptions): Promise<Answers> {
  await ledger(root);
  const [seen, { tables: list }] = await Promise.all([register(root, device), served(user, options.tables)]);
  const byId = new Map(list.map((t) => [t.id, t]));
  let seq = seen;
  let retry: string | undefined;
  for (const write of up.writes) {
    if (write.seq <= seq) continue;
    try {
      await takeOne(user, byId, device, write, options.conflict === "refuse");
    } catch (e) {
      if ((retry = passing(e))) break;
      const refused = refusalOf(e, byId);
      if (!refused) throw e;
      await root.unsafe(ANSWER, [device.id, write.seq, JSON.stringify([{ seq: write.seq, refused } satisfies Answer])]);
    }
    seq = write.seq;
  }
  const from = up.writes[0]?.seq ?? Number.MAX_SAFE_INTEGER;
  // Read again: where another request took one of these first, its answer is the answer.
  const [row] = (await root.unsafe("select seq::text, answers::text from kybersql.devices where id = $1", [device.id]).values()) as unknown as string[][];
  // One kept from before can be of a column this user is no longer sent.
  const sent = (c: { table: string; columns: object }) => Object.keys(c.columns).every((n) => byId.get(c.table)?.types.has(n));
  const answers = (JSON.parse(row![1]!) as Answer[]).filter((a) => a.seq >= from).map((a) => (a.conflicts ? { ...a, conflicts: a.conflicts.filter(sent) } : a));
  return { seq: Number(row![0]), answers, ...(up.ids && { ids: await idsFor(root, device, byId, up.ids) }), ...(retry && { retry }) };
}

/** A device sends at most 100 writes at once and nothing more until it has heard, so older answers are heard ones: they are kept for the later writes that need theirs. */
const ANSWERS_KEPT = 1000;
/** Moves the device past a write and keeps what there is to say of it, for a device that does not hear and asks again. */
const ANSWER = `update kybersql.devices set seq = greatest(seq, $2::text::bigint), seen = now(),
  answers = jsonb_path_query_array(answers, '$[last - ${ANSWERS_KEPT - 2} to last]') || $3::text::jsonb
  where id = $1::text::uuid and (seq < $2::text::bigint or $3::text::jsonb->0 ? 'conflicts')`;

/** Moves the device to a write, and says whether one it needs was refused. */
const TAKE = `update kybersql.devices set seq = $2::text::bigint, seen = now() where id = $1::text::uuid and seq < $2::text::bigint
  returning $3::text::jsonb <> '[]' and exists (select from jsonb_array_elements(answers) a where a ? 'refused' and $3::text::jsonb ? (a->>'seq'))`;

/** The ids each device was handed and has not used, by their sequence. */
const HAND = `update kybersql.devices set ids = ids || jsonb_build_object($2::text, (coalesce((ids->>$2::text)::int8multirange, '{}') + (select range_agg(int8range(v, v, '[]')) from unnest($3::text::int8[]) v))::text) where id = $1::text::uuid`;
const HELD = `select coalesce(sum(upper(r) - lower(r)), 0)::text from kybersql.devices, unnest((ids->>$2::text)::int8multirange) r where id = $1::text::uuid`;
const USE = `update kybersql.devices set ids = ids || jsonb_build_object($2::text, ((ids->>$2::text)::int8multirange - used)::text) from (select range_agg(int8range(v, v, '[]')) as used from unnest($3::text::int8[]) v) u
  where id = $1::text::uuid and (ids->>$2::text)::int8multirange @> used returning 1`;

/** Uses up the ids of the rows a write adds. Only this device's own: one made up, or handed to another, would be the row of someone who is yet to come. */
async function use(tx: TransactionSql, device: Device, tables: ReadonlyMap<string, ServedTable>, changes: Change[]): Promise<void> {
  const used = new Map<string, { table: ServedTable; column: string; ids: string[] }>();
  for (const { kind, table: name, new: next = {} } of changes) {
    const table = kind === "insert" ? tables.get(name) : undefined;
    for (const [column, sequence] of table?.sequences ?? []) {
      const id = next[column];
      if (table!.writable.includes(column) || typeof id !== "string") continue;
      const of = used.get(sequence) ?? { table: table!, column, ids: [] };
      used.set(sequence, of);
      of.ids.push(id);
    }
  }
  for (const [sequence, { table, column, ids }] of used)
    if (!ids.every((id) => /^-?\d{1,18}$/.test(id)) || !(await tx.unsafe(USE, [device.id, sequence, `{${ids}}`])).length) throw new Refusing("42501", "the server gave this device no such id", table.id, column);
}

async function takeOne(user: Sql, tables: ReadonlyMap<string, ServedTable>, device: Device, write: Write, strict: boolean): Promise<void> {
  await user.begin(async (tx) => {
    // The device's row is the client's own, which the user has no rights to: this once as the client, then as the user again.
    const [[role]] = (await tx.unsafe("select current_setting('role'), set_config('role', 'none', true)").values()) as unknown as [[string]];
    const needs = JSON.stringify(write.changes.flatMap((c) => c.needs ?? []).map(String));
    const [moved] = (await tx.unsafe(TAKE, [device.id, String(write.seq), needs]).values()) as unknown as [boolean][];
    // Sent again while the first was still running: that one has it.
    if (!moved) return;
    if (moved[0]) throw new Refusing("02000", "it changes a row whose own write was refused");
    await use(tx, device, tables, write.changes);
    await tx.unsafe("select set_config('role', $1, true)", [role]);
    const conflicts: NonNullable<Answer["conflicts"]> = [];
    for (const change of write.changes) {
      const table = tables.get(change.table);
      if (!table) throw new Refusing("42P01", "that table is not served here", change.table);
      const over = await apply(tx, table, change, strict);
      if (over) conflicts.push({ table: table.id, key: change.key, columns: over });
    }
    if (!conflicts.length) return;
    // A deferred constraint can still refuse the write, and what it went over with it.
    await tx.unsafe("select set_config('role', 'none', true)");
    await tx.unsafe(ANSWER, [device.id, String(write.seq), JSON.stringify([{ seq: write.seq, conflicts } satisfies Answer])]);
    await tx.unsafe("select set_config('role', $1, true)", [role]);
  });
}

/** Makes one row's change as the user, and says which columns it went over that others had changed. */
async function apply(tx: TransactionSql, table: ServedTable, { kind, key, new: next = {}, old = {} }: Change, strict: boolean): Promise<Record<string, Text> | undefined> {
  const params: Text[] = [];
  const typed = (value: Text | undefined, column: string) => {
    params.push(value ?? null);
    return `$${params.length}::text::${table.types.get(column)}`;
  };
  /** The columns named, where this user may write each. A new row's key is theirs to give too where a default makes it up, and an id once handed out. */
  const writable = (names: string[]) => {
    for (const n of names) {
      const column = table.columns.find((c) => c.name === n);
      if (!column) throw new Refusing("42703", "that column is not served here", table.id, n);
      if (column.generated !== undefined) throw new Refusing("428C9", "that column is generated", table.id, n);
      if (!table.writable.includes(n) && !(kind === "insert" && (table.made.has(n) || table.sequences.has(n)))) throw new Refusing("42501", "that column is not one to write", table.id, n);
    }
    return names;
  };
  const run = async (text: string) => {
    const rows = (await tx.unsafe(text, params as never[]).values()) as unknown as Text[][];
    params.length = 0;
    return rows;
  };

  /** That the app's own condition holds for the row, where nothing but it says whose the row is. */
  const mine = () => {
    if (!table.guard) return "true";
    const text = renumbered(table.guard.text, params.length);
    params.push(...(table.guard.params as Text[]));
    return text;
  };
  /** Of a row as it was left, by the write and what the server's triggers made of it. */
  const stays = ([row]: unknown[][]) => {
    if (row && row[0] !== true) throw new Refusing("42501", WHY["42501"]!, table.id);
  };

  if (kind === "delete" ? !table.deletable : !table.writable.length) throw new Refusing("42501", kind === "delete" ? "rows of that table are not to be deleted" : "that table is not one to write", table.id);
  if (kind === "insert") {
    const names = writable(Object.keys(next));
    const values = names.map((n) => typed(next[n], n));
    const row = names.length ? `(${names.map(quote).join(", ")}) overriding system value values (${values.join(", ")})` : "default values";
    // A role can write what it may not read, of which nothing is returned to it.
    stays(await run(`insert into ${table.sql} as ${table.ref} ${row}${table.guard ? ` returning ${mine()}` : ""}`));
    return undefined;
  }
  if (kind !== "update" && kind !== "delete") throw new Refusing("42703", "that is no change to a row of this table", table.id);
  if (Object.keys(key).length !== table.key.length || !table.key.every((k) => typeof key[k] === "string")) throw new Refusing("42703", "that is not the table's key", table.id);
  // Another user's row is one that is not there.
  const where = () => `${table.key.map((k) => `${table.ref}.${quote(k)} = ${typed(key[k], k)}`).join(" and ")}${table.guard ? ` and ${mine()}` : ""}`;
  // As jsonb, which every type has and whose equality is of values: 1.0 is 1.00.
  const moved = (n: string) => `to_jsonb(${table.ref}.${quote(n)}) is distinct from to_jsonb(${typed(old[n], n)})`;

  const names = kind === "update" ? writable(Object.keys(next)) : [];
  if (kind === "update" && !names.length) {
    // It set nothing to another value, and a trigger of the app's still did something of it: this one is to run as well.
    const same = quote(table.writable[0]!);
    stays(await run(`update ${table.sql} ${table.ref} set ${same} = ${table.ref}.${same} where ${where()} returning ${mine()}`));
    return undefined;
  }
  const compared = Object.keys(old).filter((n) => table.columns.some((c) => c.name === n && c.generated === undefined));
  let over: Record<string, Text> | undefined;
  if (compared.length) {
    const theirs = compared.map((n) => `case when ${moved(n)}${kind === "update" ? ` and to_jsonb(${table.ref}.${quote(n)}) is distinct from to_jsonb(${typed(next[n], n)})` : ""} then json_build_array(${table.ref}.${quote(n)}::text)::text end`);
    // Locked, so that nothing changes between what is reported here and the update.
    const [row] = await run(`select ${theirs.join(", ")} from ${table.sql} ${table.ref} where ${where()}${kind === "update" ? " for no key update" : ""}`);
    const found = row && compared.flatMap((n, i) => (row[i] === null ? [] : [[n, (JSON.parse(row[i]!) as [Text])[0]] as const]));
    if (found?.length) over = Object.fromEntries(found);
    if (over && strict) throw new Refusing("40001", "someone else changed it first", table.id, Object.keys(over)[0]);
  }
  const guard = kind === "delete" && strict ? compared.map((n) => ` and not (${moved(n)})`).join("") : "";
  const written =
    kind === "update"
      ? await run(`update ${table.sql} ${table.ref} set ${names.map((n) => `${quote(n)} = ${typed(next[n], n)}`).join(", ")} where ${where()} returning ${mine()}`)
      : await run(`delete from ${table.sql} ${table.ref} where ${where()}${guard} returning 1`);
  if (kind === "update") stays(written);
  if (written.length) return over;
  // Nothing written: the row is gone, or a policy keeps it from this user, which Postgres does not say.
  const [there] = await run(`select 1 from ${table.sql} ${table.ref} where ${where()}`);
  if (there) throw guard ? new Refusing("40001", "someone else changed it first", table.id) : new Refusing("42501", WHY["42501"]!, table.id);
  if (kind === "update") throw new Refusing("02000", "the row is gone", table.id);
  return undefined;
}

/** Ids from the tables' own sequences, for rows a device is yet to insert. */
async function idsFor(root: Sql, device: Device, tables: ReadonlyMap<string, ServedTable>, wanted: NonNullable<Up["ids"]>): Promise<NonNullable<Answers["ids"]>> {
  const out: NonNullable<Answers["ids"]> = {};
  for (const [id, columns] of Object.entries(wanted))
    for (const [column, count] of Object.entries(columns)) {
      const table = tables.get(id);
      const sequence = table?.adds ? table.sequences.get(column) : undefined;
      if (!sequence) continue;
      const [[held]] = (await root.unsafe(HELD, [device.id, sequence]).values()) as unknown as [[string]];
      const n = Math.min(IDS_AT_ONCE, count, IDS_HELD - Number(held));
      if (n <= 0) continue;
      const rows = (await root.unsafe("select nextval($1::text::regclass)::text from generate_series(1, $2::text::int)", [sequence, String(n)]).values()) as unknown as string[][];
      const ids = rows.map(([v]) => v!);
      await root.unsafe(HAND, [device.id, sequence, `{${ids}}`]);
      (out[id] ??= {})[column] = ids;
    }
  return out;
}

// ---------------------------------------------------------------------------------------------
// What a route gives away, for its app's own tests.

export interface SyncedSummary {
  /** Each table, what its user is sent of it and what they may write. */
  tables: Record<string, { reads: string[]; writes: string[]; deletes: boolean; public: boolean }>;
  /** All the SQL of the database's own that a browser is sent. */
  sql: string[];
}
type Given = Pick<SyncTablesOptions, "client" | "tables" | "functions">;

/** What `syncTables()` sends a browser and takes from it, given the same options: for a snapshot test, which then says when a migration changes it. */
export async function inspectSync({ client, tables, functions }: Given): Promise<SyncedSummary> {
  const from = await served(client as Sql, tables, functions);
  const shape = await from.shape();
  return {
    tables: Object.fromEntries(from.tables.map((t) => [t.id, { reads: t.columns.map((c) => c.name), writes: [...t.writable], deletes: t.deletable, public: t.public }])),
    sql: [...shape.enums.map((e) => `create type ${quote(e.schema)}.${quote(e.name)} as enum (${e.labels.map(literal).join(", ")})`), ...shape.made.map((m) => m.or ?? m.sql), ...shape.tables.map(createTable), ...shape.also, ...shape.triggers],
  };
}

/** The rows two users are both sent, those of public tables aside: for a test that nobody is sent another's. */
export async function sharedRows(one: Given, other: Given): Promise<{ table: string; key: string }[]> {
  const rows = async ({ client, tables, functions }: Given) => {
    const from = await served(client as Sql, tables, functions);
    const { text, params } = union(from)["~kybersql"];
    const all = (await (client as Sql).unsafe(text, params as never[]).values()) as unknown as string[][];
    return all.flatMap(([i, key]) => (from.tables[Number(i)]!.public ? [] : [{ table: from.tables[Number(i)]!.id, key: key! }]));
  };
  const [a, b] = await Promise.all([rows(one), rows(other)]);
  const has = new Set(b.map((r) => `${r.table} ${r.key}`));
  return a.filter((r) => has.has(`${r.table} ${r.key}`));
}

// ---------------------------------------------------------------------------------------------
// One device's connection.

interface Outlet {
  /** Bytes written and not yet taken by the network. */
  queued(): number;
  write(text: string): void;
  end(): void;
  closed(listener: () => void): void;
}

function nodeOutlet(to: NodeResponse): Outlet {
  const encoder = new TextEncoder();
  return {
    queued: () => to.writableLength,
    write(text) {
      if (!to.headersSent) to.writeHead(200, SSE);
      to.write(encoder.encode(text));
    },
    end: () => void to.end(),
    closed: (listener) => void to.on("close", listener),
  };
}

function fetchOutlet(signal: AbortSignal): [Outlet, ReadableStream<Uint8Array>] {
  const encoder = new TextEncoder();
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  let over = () => {};
  const stream = new ReadableStream<Uint8Array>({ start: (c) => void (controller = c), cancel: () => over() }, { highWaterMark: 1, size: (chunk) => chunk.byteLength });
  // One the runtime has cancelled already throws, and is over all the same.
  const attempt = (what: () => void) => {
    try {
      what();
    } catch {
      over();
    }
  };
  const outlet: Outlet = {
    queued: () => 1 - (controller.desiredSize ?? 1),
    write: (text) => attempt(() => controller.enqueue(encoder.encode(text))),
    end: () => attempt(() => controller.close()),
    closed(listener) {
      over = listener;
      if (signal.aborted) listener();
      signal.addEventListener("abort", () => (listener(), outlet.end()), { once: true });
    },
  };
  return [outlet, stream];
}

function tell(error: unknown, { onError }: SyncTablesOptions): void {
  if (onError) queueMicrotask(() => onError(error));
  else process.emitWarning(`A device's sync ended: ${error instanceof Error ? error.message : String(error)}`, "KyberWarning");
}
