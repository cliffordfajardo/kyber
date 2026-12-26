# kybersql

A Postgres client whose queries can also be read live:

```ts
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);                      // postgres.js's options, as it reads them

const todos = await sql`select id, title from todos where owner = ${owner} order by id`;

await using live = await sql`select id, title from todos where owner = ${owner} order by id`.watch({
  key: (todo) => todo.id,                                            // what identifies a row, so an update reads as a change
  onAdded(e) {},
});
```

Part of [Kyber](../README.md), `kybersql` wraps [postgres.js](https://github.com/porsager/postgres) 4.1's `postgres()` (exported as both named and default export, so existing postgres.js imports only need a package rename).

- **Postgres:** preview supporting Postgres 14 to 19 (some hosted providers may not allow arbitrary extension installations). Live queries require the [kyber](../extension/README.md) extension in the database; ordinary queries work on any Postgres.
- **Node:** runs on Node 18.18+ (18 line) and 20.4+. Examples using `await using` run directly on Node 24+; on older Node, compile TypeScript to ES2022 or lower.

## What kybersql adds

`kybersql` adds live queries, per-user identities, Standard Queries, read-replica routing, and client-scoped connections to postgres.js:

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });
await user`select * from todos`;                                     // as that user: its transactions, reserve(), cursors and watch() too

await sql.query(listTodos, { owner: "ada" });                        // a Standard Query, such as a Reylo import
await using todos = await sql.watch(listTodos, { owner: "ada" });    // live

postgres(url, { replicas: [replica1Url, replica2Url] });             // reads on read replicas, never stale
postgres(url, { watchUrl: standbyUrl });                             // live queries on a standby

const conn = await sql.openConnection();                             // rows that end with one of the app's clients
```

Everything else is upstream postgres.js 4.1.1 — helpers, `sql.begin()`, `reserve()`, `listen()`, `subscribe()`, errors, and types — and the postgres.js test suite passes against `kybersql`.

Live queries decode rows using the client's parsers, `types`, `transform`, and `.parsers()`, and cast typed parameters (`Date`, `Buffer`, `sql.json()`) in the SQL text. Because a live query watches a single result set, `.watch()` refuses:

- queries inside `sql.begin()`;
- queries with `.values()` or `.raw()`;
- batches, cursors, `forEach()`, streams, and `describe()`.

### TLS in connection URLs

Verify the server's certificate and require TLS 1.3 directly in the URL:

```ts
const sql = postgres("postgres://db.example.com/app?sslmode=verify-full&ssl_min_protocol_version=TLSv1.3");
```

TLS parameters accepted in connection URLs:

- **Protocol bounds:** The `ssl_min_protocol_version` and `ssl_max_protocol_version` parameters map to Node's `ssl` options, require TLS, and default to `verify-full` if no `sslmode` is given. They cannot be combined with `prefer`, `allow`, `disable`, a custom socket, or a prebuilt TLS context.
- **Legacy options:** Passing `requiressl=1` encrypts without verifying identity, and `gssencmode=disable` is accepted as a no-op.
- **Channel binding:** Setting `channel_binding=require` keeps live queries on the Postgres wire protocol and skips the HTTPS path (which sends the password in a header).

### Exact values

The `exact` type map decodes six built-in Postgres types (and their arrays) without lossy JS conversions across both awaited and live queries. Custom database types (such as `hstore` or domains) still use postgres.js defaults:

```ts
import { postgres, exact } from "kybersql";

const sql = postgres(url, { types: exact });                         // or { ...exact, ...yourTypes }
// int8         a BigInt, not a string
// timestamptz  ISO 8601 text in UTC to the microsecond, not a Date
// timestamp    ISO 8601 text with no zone, not a Date
// date         its text, not a Date
// interval     an ISO 8601 duration, not Postgres's text
// bytea        a Uint8Array, not a Buffer
```

Non-default `DateStyle` or `IntervalStyle` session output is refused with a message naming the setting to change. Because Postgres rejects extended year syntax (`+012345`) and leading-minus ISO durations (`-P1D`) as inputs, binding those back as parameters is refused — pass Postgres syntax (`12345-01-01`, `P-1D`) instead.

### Tracing

Live queries publish lifecycle events on the `kybersql:live` Node diagnostics channel alongside postgres.js's own channels:

```ts
import diagnostics from "node:diagnostics_channel";

diagnostics.subscribe("kybersql:live", (e) => {
  // { event: "start", query, rows }
  // { event: "delivery", query, rows, events, txids, resynced }
  // { event: "error", query, error }
});
```

## Queries

Run any Standard Query through `sql.query()`, including inside transactions and `sql.as()` identities:

```ts
const todos = await sql.query(listTodos, { owner: "ada" });          // a Standard Query, such as a Reylo import: Todo[]
const todo = await sql.query(getTodo, { id: 7 });                    // Todo | null, by its cardinality

await sql.begin(async (tx) => {                                      // postgres.js's transaction
  await tx.query(addTodo, { owner: "ada", title: "Ship" });
});
```

Parameters pass through the query's `encode`, rows are read as Postgres text, and results come back through `decode` (or column decoders plus `output`). Queries targeting another database, queries whose returned columns no longer match their generated types, and clients configured with a `transform.row` hook are refused.

### As an identity

Use `sql.as(identity)` to run queries under another role (one the login role may `SET ROLE` to) and custom settings over the same pool, enforcing row-level security per user. Role names match Postgres identifiers literally (`Admin` means `"Admin"`, not `admin`):

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });

await user.query(listTodos, { owner });                              // as that user, and nothing after it on the connection
await user.begin(async (tx) => {});                                  // every statement in it as that user, savepoints included
await using live = await user.watch(listTodos, { owner });           // the live query reruns as that user, every time
```

Each single statement sends its role, `set_config(…, true)` settings, and SQL in one round trip as one implicit transaction, so deferred triggers and `WITH HOLD` cursors also run as that identity. Immediately after the statement — regardless of success or error — the session resets cleanly:

- **Role:** `RESET SESSION AUTHORIZATION`.
- **Settings:** `RESET ALL`, restoring connection startup options and clearing custom settings.
- **Session state:** clears cursors, `LISTEN`s, session advisory locks, temp tables, sequence `currval`, and SQL-prepared statements while keeping postgres.js's prepared statements intact.

How identity execution stays safe and fast:

- **Full isolation:** Nothing set inside a statement, trigger, or `SECURITY DEFINER` function leaks to the next query. Unauthorized roles are rejected before running.
- **Pipelined lanes:** Identity queries pipeline over up to half the pool's connections, releasing idle lanes after a few milliseconds. Each reset writes a unique token checked by the next statement; if a reset is interrupted, trailing statements retry on another lane and the tainted connection is closed. Statements with an `AbortSignal` always take a dedicated connection.
- **Restrictions:** Explicit `BEGIN`/`COMMIT`/`ROLLBACK` statements and `COPY` are refused (use `user.begin()`, which also rejects inner `COMMIT`s), `largeObject`, `listen`, and `subscribe` are omitted, and `standard_conforming_strings` is refused alongside wire-encoding settings (`DateStyle`, `IntervalStyle`, `extra_float_digits`, `client_encoding`). Multi-statement SQL runs in its own transaction.
- **Prepared statements:** Postgres settles parts of a statement when it first parses and plans it, such as the value of `'2026-02-01'::timestamptz` in the session's `TimeZone`, and whether the role may use a schema the SQL names. So each role, and each combination of built-in settings, has prepared statements of its own. Custom settings (`app.tenant_id`, `request.jwt.claims`), timeouts, and `application_name` don't count, so tenants or users of one role share theirs. A client keeps statements for up to 100 combinations. Past that, a new combination's statements are parsed on every run, with the same results and usually one more round trip.
- **Matching identity on `watch()`:** A live query runs as the identity of the `sql` that built it; passing a query built on another `sql` to `user.watch(query)` fails with an error showing how to build or watch it on the matching client.
- **Shared live reruns:** Live queries with the same SQL, parameters, role, and settings share one worker rerun and one client subscription ([below](#shared-subscriptions)). A role bypassing RLS with no per-user settings reruns once for all viewers; per-user RLS reruns once per distinct user, sharing one query plan where possible.

### Connections

Tie ephemeral rows (cursors, presence) to a client's lifetime by referencing `kyber.connections` with `sql.openConnection()`:

```sql
grant references (id) on kyber.connections to app;  -- unless app owns the database
create table cursors (
  connection_id uuid not null default kyber.connection_id() references kyber.connections on delete cascade,
  x int,
  y int
);
```

```ts
const conn = await sql.openConnection();
await sql.as({ settings: conn.settings })`insert into cursors (x, y) values (${x}, ${y})`;  // connection_id is conn.id
socket.on("close", () => conn.close());                                                    // its cursors go too

sql.as({ role: "authenticated", settings: { "request.jwt.claims": claims, ...conn.settings } });  // beside a user's identity
```

Connection lease lifecycle and privileges (requires Kyber preloaded; see [extension rules](../extension/README.md#connections)):

- **Proxy lease:** The client opens one proxy for its connections, renews it every third of `proxyLapse` (30 s default), and closes it on `sql.end()`. If the process dies, the proxy lapses and Postgres deletes its connections and cascading rows. Each connection's `ended` promise resolves to `"closed"` or `"lapsed"`.
- **Foreign keys:** Creating a foreign key to `kyber.connections` (or `kyber.proxies`) requires `REFERENCES (id)` from the database owner and a `uuid` column (or a domain over `uuid`). Any other column type is refused with SQLSTATE `42804` on `CREATE TABLE`, `ALTER TABLE ADD`, or `ALTER COLUMN TYPE`. Grant `REFERENCES (id)` only to trusted roles, as referencing foreign keys and triggers run in the session that closes the connection.

### Prepared statements

Each statement is prepared on first use per connection (and [per role and built-in settings](#as-an-identity) under `sql.as()`), and keeps the parameter types inferred on that first parse:

```ts
const sql = postgres(url, { prepare: false });                       // every statement unnamed, for a pooler that hands each transaction another backend
const sql = postgres(url, { prepareWrites: false });                 // a statement that writes, with parameters, parsed afresh every time
```

Why `prepareWrites: false` exists:

- **Column-type migrations:** After a migration changes a column's type, a cached prepared write can still parse a compatible value under the old type and silently cast it. Setting `prepareWrites: false` re-parses parameterized writes every time (including inside transactions and reserved connections).
- **Write detection:** Any statement containing `INSERT`, `UPDATE`, `DELETE`, or `MERGE` outside strings, quoted identifiers, and comments counts as a write (including writable CTEs). Writes hidden inside SQL functions (`select add_todo($1)`) stay prepared. Live queries are unaffected because the worker manages its own plans.

### Cancelling

Pass an `AbortSignal` via `.signal()` (or `{ signal }` after the input on `sql.query()`, using `undefined` when a query has no input):

```ts
await sql`select id, title from todos`.signal(AbortSignal.timeout(500));    // a timeout for one call
await sql.query(listTodos, { owner: "ada" }, { signal });
await sql.query(listAll, undefined, { signal });
```

Because Postgres cancels by backend PID rather than statement ID, a late cancel can accidentally abort the next query on a pooled connection. Isolate signalled queries onto dedicated connections that close on abort:

```ts
const sql = postgres(url, { isolateCancels: true });                 // a statement with a signal on a connection of its own
```

Outside transactions and reserved connections, `isolateCancels: true` closes the connection after a cancel instead of returning it to the pool. Identity queries (`sql.as()`) with a signal always isolate cancels.

### Read replicas

Route read queries to physical standbys while guaranteeing read-your-writes consistency for every commit already visible on the primary. Each replica URL merges with client options (not the primary URL's credentials or settings):

```ts
const sql = postgres(primaryUrl, { replicas: [replica1Url, replica2Url] });

await sql.query(updateProfile, { id, name });                        // the primary
const profile = await sql.query(getProfile, { id });                 // a replica, which sees the update
await sql.begin(async (tx) => {});                                   // always the primary
```

Before each replica read, `kybersql` fetches the primary's WAL insert LSN (coalescing concurrent requests). On Postgres 19, the replica waits up to 50 ms via `WAIT FOR LSN` in the same round trip; on Postgres 14–18, it polls replay every millisecond for up to 50 ms.

The replica checks call standard `PUBLIC` functions (if a role or host lacks any of them, reads fall back to the primary with a warning):

```sql
-- on the primary
pg_current_wal_insert_lsn(), pg_walfile_name(pg_lsn), pg_control_system()
-- on each replica
pg_control_system(), pg_control_checkpoint()
-- on each replica, before Postgres 19
pg_last_wal_replay_lsn(), pg_is_in_recovery()
```

Top-level `SELECT`, `WITH`, `VALUES`, and `TABLE` statements (including `sql.as()` identities) round-robin across replicas. Everything else stays on the primary:

- transactions, reserved connections, writes, `SHOW`, and multi-statement `sql.unsafe` strings;
- batches, cursors, `forEach()`, streams, and `describe()`;
- reads referencing `pg_*` views/functions (advisory locks, `pg_notify`, `pg_stat_activity`, etc.);
- row-locking queries, sequence operations (`last_value`), `set_config`, `setseed`, `dblink`, or `SELECT INTO`;
- reads referencing `in_hot_standby`, `transaction_read_only`, or `default_transaction_read_only`.

Routing inspects SQL outside comments, strings, and dollar quotes. A function call can still execute side effects on a replica, and `SELECT * FROM seq` on a sequence can read up to 32 cached values ahead of the primary.

A read automatically retries on the primary (without penalizing the replica) when:

- replay misses the 50 ms window (for example, unflushed `synchronous_commit = off` or [loss-window](../extension/README.md#loss-windows) commits);
- all `max` replica connections stay busy for 1 second;
- the replica rejects the statement as read-only (e.g., a writing function);
- a recovery conflict or standby-only error occurs (unlogged tables, primary-only functions, temp tables);
- the replica connection drops.

A replica is sidelined for 5 seconds when:

- its timeline diverges from the primary (briefly after failover);
- it leaves recovery mode, or is starting up / shutting down;
- it is unreachable or health checks time out after 1 second;
- its role or host lacks required check functions.

Three operational caveats:

- **Timeline detection:** Timeline checks read the last restartpoint — plus the WAL receiver if the replica role has `pg_read_all_stats`. Without that role, a replica following a newly promoted standby while the old primary still accepts writes may serve the promoted timeline until its next restartpoint.
- **Cluster verification:** Any replica that cannot be proven to belong to the primary's cluster (matching system identifier) is never queried and logs a warning. Application SQL errors return directly without fallback.
- **Direct routing:** Each replica URL must connect to one standby (not a transaction pooler fanning across multiple standbys) and gets its own pool of `max` connections. Live queries ignore `replicas` and use `watchUrl` instead.

## Live queries

To stream row changes without waiting for an initial snapshot, iterate `.changes()`:

```ts
type Todo = { id: number; title: string };
const todos = sql<Todo[]>`select id, title from todos where owner = ${owner} order by id`;
const key = (row: Todo) => row.id;

for await (const change of todos.changes({ key })) {
  console.log(change.kind, change.row);
  break;                                          // closes only this loop
}
```

Each loop starts subscribing on its first read and skips the initial snapshot (writes during startup may already be included in that snapshot).

To read both the initial result and every subsequent change from one handle, use `.watch()`:

```ts
await using live = await todos.watch({ key, onValue: rows => console.log(rows) });
console.log(live.initialData);                     // the callback only sees later changes
for await (const change of live) {
  console.log(change.kind, live.data);             // current rows
}
```

Start your `for await` loop before the next `await` so you don't miss early changes. A separate `.changes()` call opens its own snapshot.

Running live queries lazily opens a second pool of up to `max` connections (inheriting `idle_timeout`) so subscriptions do not wait behind app queries, plus one dedicated listener (`application_name: "kybersql live"`). That puts a single client's ceiling at `2 * max + 1` server connections — size for it under PgBouncer, serverless, or small Postgres limits.

### Serving a browser

Pass a Web `Request` or Node `ServerResponse` to `sse()`, or an accepted WebSocket to `websocket()`, alongside any live query:

```ts
import { sse, websocket } from "kybersql";

// HTTP route (Next.js, Hono's c.req.raw, Express res, Fastify reply.raw)
export async function GET(req: Request) {
  return sse(req, sql<Todo[]>`select id, title from todos order by id`);
}

// WebSocket (Hono, ws, Bun, or Deno)
wss.on("connection", (socket) => {
  websocket(socket, sql<Todo[]>`select id, title from todos order by id`);
});
```

Read either transport in React with `useLive()` from `kybersql/react` (optional peer: React 18+), or without React using `watch()` from `kybersql/browser`:

```tsx
import { useLive } from "kybersql/react";
import type { GET } from "./api/todos/route";

const { data: todos, status, error } = useLive<typeof GET>("/api/todos");
```

Both functions take the same query arguments: an object of queries (`sse(req, { todos, lists })`) to multiplex on one connection, `sql` before a Drizzle, Kysely, or Standard Query, or `sql.as(user)` for row-level security.

- **Options and sharing:** Both accept `throttle`, `expiresAt`, and `onError`, and share one live query and one JSON encoding across all viewers of the same query and identity. Bundlers keep only whichever function you import.
- **Reconnects and values:** Sends the full result once and row edits thereafter, reconnects automatically, sends only SQLSTATE codes on Postgres errors, and encodes `Date`, `bigint`, and `bytea` as JSON strings.
- **Limits:** HTTP/1.1 allows about six connections per origin (use HTTP/2, `websocket()`, or multiplexed queries). Your route owns auth and WebSocket `Origin` checks, and `sql.as(user)` tracks one live query per distinct identity.

For tRPC or oRPC subscriptions that stream an async generator, pass the query and the subscription's `signal` to `generator()` (yields the full result on each change; use `sse()` or `websocket()` outside those frameworks for row-level diffs):

```ts
import { generator } from "kybersql";

export const appRouter = t.router({
  todos: t.procedure.subscription(({ signal }) => {
    return generator(sql<Todo[]>`select id, title from todos order by id`, { signal });
  }),
});
```

To sync a served list into a TanStack DB collection with optimistic writes, pass `kyberCollectionOptions()` from `kybersql/tanstack-db` to `createCollection()` (optional peer: `@tanstack/db` 1.0.0-rc.1.8+; see [TanStack DB](https://kybersql.com/docs/recipes/tanstack-db)).

### Cloudflare Workers

Turn on the `nodejs_compat` flag, set a compatibility date of 2025-05-05 or later, and create the client inside the handler:

```ts
import { postgres, sse } from "kybersql";

export default {
  async fetch(req: Request, env: Env) {
    const sql = postgres(env.DATABASE_URL);
    return sse(req, sql<Todo[]>`select id, title from todos order by id`);
  },
};
```

- **Connections aren't shared:** A Worker can't use a connection another request opened, so each viewer holds one or two of its own. Serve a page with many viewers from a regular server, where they share one live query.
- **TLS needs a public certificate:** Workers check the certificate even with `sslmode=require`, and only trust public authorities.

### Offline

`kybersql/pglite` is the same `sql` on a Postgres in the browser ([PGlite](https://pglite.dev), an optional peer). It reads and writes with no network, and syncs with yours through a route that `syncTables()` answers:

```ts
import { syncTables } from "kybersql/pglite/server";

async function handler(req: Request) {                                // GET streams rows, POST takes writes
  const { userId } = await session(req);
  const client = sql.as({ role: "authenticated", settings: { "app.user_id": userId } });
  return syncTables(req, {
    client,
    user: userId,
    tables: {
      labels: {},                                                      // to read
      todos: { writable: ["list_id", "title", "done"], deletable: true },
    },
  });
}
export { handler as GET, handler as POST };
```

```ts
import { postgres } from "kybersql/pglite";

const sql = postgres("/api/sync", { pglite: { user: userId } });      // returns at once

await sql`insert into todos ${sql({ list_id, title })}`;              // saved locally, and sent when it can be
await using todos = await sql`select * from todos order by created_at`.watch({ key: (t) => t.id, onValue: render });
```

Until you say more, a table is one to read. `writable` names the columns a user may write, and a write to another fails at once locally and again on the server, so a column added next year is not one your users can set.

Options go under `pglite`, which holds what is new in this client. Outside it a name would mean what it means to postgres.js, where `user` is a database role, so anything else throws.

In React, `useLive()` from `kybersql/pglite/react` takes the query where `kybersql/react`'s takes a URL, and returns the same `{ data, status, error }`. It needs no dependency list, and components that read one query share it:

```tsx
import { useLive } from "kybersql/pglite/react";

const { data: todos, error } = useLive(sql<Todo[]>`select * from todos where list_id = ${id}`);
```

A function that takes `Sql` from `kybersql/pglite` runs on your server too, since that type is what both clients do:

```ts
import type { Sql } from "kybersql/pglite";                           // not from "kybersql", whose Sql is a server's alone

export const openTodos = (sql: Sql, listId: string) =>
  sql<Todo[]>`select * from todos where list_id = ${listId} and not done`;

await openTodos(sql.as(user), listId);                                // server
const { data } = useLive(openTodos(sql, listId));                     // browser
```

Drizzle and Kysely run in the browser too, and [`live()`](#drizzle-and-kysely) watches their queries there as on a server. Only how `db` is made differs, so a function that takes `db` is shared:

```tsx
import { live } from "kybersql/drizzle";
import { drizzle } from "kybersql/pglite/drizzle";                    // not drizzle-orm/postgres-js, which needs Node

const db = drizzle(sql, { schema });

await db.insert(todos).values({ listId, title });                     // saved locally, and sent when it can be
await using open = await sql.watch(live(db.select().from(todos)), { onValue: render });
const { data } = useLive(live(db.select().from(todos)), sql);         // in React, with the sql that runs it
```

For Kysely, `new Kysely({ dialect: dialect(sql) })` with `dialect` from `kybersql/pglite/kysely`, and `live` and `liveQueries` from `kybersql/kysely`.

Effect SQL runs in the browser through `layer(sql)`, which provides the `SqlClient` an Effect asks for. Its rows are those [@effect/sql-pg](#effect) gives on a server, so an Effect that takes `SqlClient` is shared, and `watch()` is its live query:

```ts
import { Effect, Stream } from "effect";
import { SqlClient } from "effect/sql";
import { layer, watch } from "kybersql/pglite/effect";                // on a server: PgClient.layer(), and watch from kybersql/effect

const program = Effect.gen(function* () {
  const db = yield* SqlClient.SqlClient;
  yield* db.withTransaction(db`insert into todos ${db.insert({ list_id, title })}`);
  yield* Stream.runForEach(watch(db<Todo>`select * from todos`), (rows) => Effect.sync(() => render(rows)));
});
await Effect.runPromise(program.pipe(Effect.provide(layer(sql))));
```

`layer(sql, { transformResultNames, transformQueryNames, transformJson })` takes the options `PgClient.layer()` does. An interrupt ends a wait for a transaction, but a write already sent may still be made. JSON goes as `JSON.stringify(value)`, since `sql.json()` is `PgClient`'s alone, and `reserve` fails: the local database has one connection.

- **Shared functions:** They can read the tables you sync, with the functions and views you name (below). A count is of the rows held locally, `current_user` is not the user and `current_setting('app.user_id')` is empty, and a write the server will refuse succeeds locally first. The local database takes the server's time zone, and sorts text as a language does where the server does. `TransactionSql` is either's transaction, `Fragment` a piece of a query, and `PgliteSql` this whole client, with `sync()`, `status`, `unsent`, `error` and `forget()`. `instanceof PostgresError`, from `kybersql/pglite`, holds for both clients' errors. `sse()` does not take a shared function's query yet.
- **Tables:** The local database makes its tables from the server's catalog, so there is no second schema to keep. Each needs a primary key, or a unique one that is never null. Together they are one live query, within its limits (100,000 rows and 8 MB by default).
- **Whose rows:** Row-level security says it where a table has it. Say it in the route for one that has none: ``bookmarks: { where: sql`owner = ${userId}`, writable: ["title"] }``. A user is then sent the rows the `where` holds for, may write only those, and may not leave one it does not hold for. A table for everyone to read and nobody to write is `prices: { public: true }`. A table with none of the three is refused, and so is a `client` that goes past a table's policies.
- **What a user may write:** The columns in `writable`, in the rows they may write, and `deletable: true` for deletes. A new row's key is theirs to give where a default makes it up, a `uuid` say, and the server hands out those of a sequence. List any other key column like the rest. What the other columns of a new row hold is your defaults' and triggers' to say: with `created_at` not listed, its time is when the server heard, and listed, when it was written offline. In a table with no row-level security, list `owner` or give it a default, so that the `where` holds.
- **Part of a table:** `columns: ["id", "title"]` sends only those, and no index, check, default or generated column that speaks of the others. On a table with row-level security, a `where` picks which of the user's rows to send, ``where: sql`not archived` ``, and the policies alone say what they may write.
- **Your own SQL:** Name the functions, procedures and views the local database is to have, `tables: ["todos", "open_todos"], functions: ["touch"]`, and they work there as they are. A trigger runs there where its function is named, so a `before update` trigger sets `updated_at` with no network, and every trigger still runs on the server. A function named is sent whole, comments and all, for any user to read. One that is `security definer` cannot be named, nor can an extension's or a view of a table that is not synced.
- **Triggers:** The server is sent what a statement asked for, not what the local triggers made of it, and its own triggers do that work again. What one makes up, a random code say, becomes the server's when the write arrives. Writes arrive a row at a time, so a `for each statement` trigger runs there once for each row: have it recount, not add one.
- **Users:** `pglite.user` names whose rows the local database holds. It has to be the `user` that `syncTables()` is given, or it is turned away: what Ada wrote offline cannot go out as Bob. Take `user` and `client` from the same session, since `client` is who the reads and writes run as.
- **Writes:** Each local transaction is one on the server, run as the user and made once however often it is sent. One the server refuses is undone locally, and kept until `pglite.onRefused` has heard of it. Later writes to a row it had made, or whose key it had changed, are refused with it. What a foreign key cascades to is left to the server's own.
- **Conflicts:** An update sends only the columns it changed. For the same column, the last to arrive wins, and `pglite.onConflict` tells its writer what it replaced. `conflict: "refuse"` in `syncTables()` refuses it instead.
- **Extensions:** `postgres(url, { pglite: { extensions: { vector } } })`, with `vector` from `@electric-sql/pglite-pgvector`, runs pgvector queries offline.
- **State:** `sql.status` is `"live"` while the server is followed and `"connecting"` with no network, `sql.unsent` counts the transactions still to send, and `sql.error` says what went wrong. `pglite.onStatus` hears of all three. `sql.sync()` waits until earlier writes have reached the server and its commits are here, and `todos.sync()` until the result shows them. Both reject after `timeout` (10 s default), so with no network too. `sql.forget()` deletes everything in the local database, your own tables there too, for signing out.
- **Security:** Everything in the local database is the user's to read and change, so the server makes every check again. A request carries rows, never SQL. `inspectSync()` lists what a user is sent and may write, and `sharedRows()` finds rows two users are both sent, for your tests to hold. How often a user may ask is your route's to limit. It has had no outside security review.
- **Limits:** `set n = n + 1` sends the resulting number, not the sum. The local database has one connection, so use the `sql` that `begin()` gives you inside it. Cursors, `types`, `transform` and Standard Queries are not there yet, nor is Drizzle 1.0. The page needs https or localhost, and a service worker to open offline.

The [offline example](../examples/offline/README.md) runs all of this.

### Watch options

Use `sql.watch` with a tagged template, SQL string, `sql\`…\`` query, or Standard Query (or call `.watch(options)` on any `sql\`…\`` query). It resolves once the initial result arrives:

```ts
await using live = await sql.watch<{ id: number; title: string }[]>`
  select id, title from todos where owner = ${"ada"} order by id
`;
await using live2 = await sql.watch<{ id: number; title: string }[]>(
  "select id, title from todos where owner = $1 order by id",
  ["ada"],
  { key: (r) => r.id },                                            // optional: key, signal, onWaiting, share, together, throttle, expiresAt, onAdded/onChanged/onRemoved/onValue/onError
);
await using live3 = await sql.watch(listTodos, { owner: "ada" }, { // a Standard Query; resolves once its first result is in
  onAdded(e) {},                                                   // { row, newIndex, key, txids }
  onChanged(e) {},                                                 // { row, previous, oldIndex, newIndex, key, txids }
  onRemoved(e) {},                                                 // { row, oldIndex, key, txids }
  onValue(value) {},                                               // the whole result after each change, never for the first
  onError(e) {},                                                   // the live query failed, after it resolved
  key: (t) => t.id,                                                // and signal, onWaiting, share; for a role, sql.as(identity).watch(…)
});
await using live4 = await sql`select id, title from todos where owner = ${"ada"} order by id`.watch({ key: (r) => r.id, onAdded(e) {} });   // a query of postgres.js's

live.initialData;                                 // the first result, frozen: never mutated
live.data;                                        // the result now, kept current by every change (a list in place)
for await (const e of live) …                     // the changes, from when the loop starts; ending it ends only the loop
for await (const b of live.batches()) …           // { events, value, txids, resynced } per delivery of changes
live.runCount; live.status; live.repairCount;             // how many times it ran, its state, how often its result was made again
await live.sync();                                // the result reflects every transaction committed before the call
await live.awaitTxId(txid);                       // …and this one, once it commits (pg_current_xact_id()::text)
await live.close();                               // or `await using`, or the signal
```

For list results, `live.data` mutates one array in place: changed rows become new objects, while untouched rows (even moved ones) keep object identity:

```ts
const list = live.data, row = list[3], other = list[0];
// a commit changes row 3, and nothing else
live.data === list;     // true: the list is edited in place
live.data[3] === row;   // false: a changed row is a new object
live.data[0] === other; // true
```

How `data` and coordinated delivery work:

- **Values vs. lists:** Single-row, `null`, or scalar results replace `live.data` on change. `onValue` receives a fresh array each time, and `initialData` stays frozen. On a full `resynced` batch, the array reference stays the same but every row is a new object.
- **Startup and ordering:** `.watch()` rejects if the query fails or is refused. The first result never fires change events. Changes deliver strictly in order to handlers, `live.data`, and async iterators — always after the handle resolves (with `Promise.all`, one handle's callbacks can fire before sibling promises finish).
- **Atomic cross-query delivery:** Live queries on the same client touched by one commit deliver together, waiting up to 50 ms for slower sibling queries (queries taking ≥10 ms deliver on their own; see [design.md](../docs/design.md#delivery)). Opt a single query out with `together: false`:

```ts
await using unread = await sql`select count(*)::int as n from messages where to_id = ${me} and not read`.watch({ together: false });
```

To deliver at most once every 100 ms, however many commits arrive, pass `throttle`:

```ts
await using cells = await sql`select id, value from cells where board = ${board} order by id`.watch({ throttle: 100 });
```

Each batch is the net change since the last, and `sync()` waits for the next one ([design.md](../docs/design.md#throttled-queries)).

To end a live query when a session ends, pass `expiresAt`. At that deadline (by Postgres's clock), the worker stops delivering and ends the watch with a `LiveError` (code `28000`):

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) }, expiresAt: claims.exp });
await using todos = await user`select id, title from todos order by id`.watch();
```

Pass `expiresAt` as epoch seconds (a JWT's `exp`), a `Date`, a `Temporal.Instant`, or an ISO string with an offset (epoch milliseconds are refused). An identity deadline covers every live query on that identity, and the earlier of the identity's deadline and a watch's own deadline wins ([design.md](../docs/design.md#expiring-subscriptions)).

#### Lifecycle, status, and errors

| `status` | When |
| --- | --- |
| `connecting` | Before the first result, or while reconnecting / resyncing after a worker restart, dropped connection, or lost lease. |
| `live` | Result is actively tracking every commit. |
| `closed` | After `close()`. |
| `error` | The live query terminated due to an error. |

- **Terminal errors:** Runtime SQL failures, refusals, schema/column mismatches on typed queries, revoked permissions, dropped extension, or an uncaught error/rejection in a callback set `status` to `"error"`, call `onError`, and fail active readers, `sync()`, and `awaitTxId()` with `LiveError`. Its `code` is the server's SQLSTATE when the server ended the query (`42501` for a revoked grant, `0A000` for a refusal, `28000` for a passed `expiresAt`). Without `onError` or an active reader, Node emits a process warning.
- **Reconnects and worker restarts:** Dropped connections and worker restarts are not errors — `status` becomes `"connecting"`, `live.data` keeps the last known state, and the client resyncs automatically once the new worker's slot catches up past any open transactions.
- **Backpressure:** A stalled `for await` iterator buffers up to ~256 MB before dropping updates and throwing `LiveError` on its next read (the handle and `live.data` stay alive, and a new loop resumes cleanly). Callbacks run synchronously as batches arrive and never buffer.
- **Warnings:** Slow-rerun and worker-share warnings emit `KyberWarning` process warnings at most once per minute while the query keeps running. On first startup, `onWaiting` receives slot-wait blockers (or emits a process warning if unset).

#### Events, keys, ordering, and read-your-writes

- **Row events (Firestore shape):** List results emit `added` (`row`, `newIndex`), `removed` (`row`, `oldIndex`), and `changed` (`row`, `previous`, `oldIndex`, `newIndex`) with sequential indices and minimal moves.
- **Row identity (`key`):** Matched by your `key` function, else the query's inferred unique key (e.g., Reylo's `id`), else full row equality (so an unkeyed update arrives as `removed` + `added`). Non-list results (Standard Query cardinality `one`, `maybeOne`, `none`, or non-array outputs) emit only `changed` with `value` and `previous`, and disallow row handlers at the type level.
- **Transaction IDs (`txids`):** Every batch lists newly reflected `pg_current_xact_id()::text` IDs. Under heavy DDL (including `CREATE TEMP TABLE`) or fast standby replay, a commit can decode after a run already reflected it and omit `txids`. Queries reading rows their role cannot all see (under row-level security, another role's `security_barrier` view, or a `SECURITY DEFINER` function) always return empty `txids` and send nothing for unchanged commits; both `awaitTxId()` and `sync()` still work.
- **Ordering:** Rows arrive in Postgres's order (including `ORDER BY` ties). Without `ORDER BY`, results behave as a multiset: unchanged rows keep their index, updated rows replace their old slot, and new rows append. Add a unique tie-breaker to `ORDER BY` for deterministic positions.
- **Read-your-writes:** `await live.awaitTxId(txid)` and `await live.sync()` resolve once `live.data` reflects the commit (even if it changed nothing), rejecting on rollback or after `timeout` (10 s default). `sync()` takes one round trip; `awaitTxId()` usually takes zero via server proofs.

#### Requirements, settings, and refusals

- **Server setup:** Requires `CREATE EXTENSION kyber` (and `wal_level = logical` before Postgres 19). Each distinct query calls `kyber.subscribe` once, and one shared connection reads `kyber.next`.
- **Settings and encoding:** Reruns inherit `ALTER ROLE`/`ALTER DATABASE` defaults, client `connection` options, and `sql.as()` settings (session-local `SET` calls are ignored). All database encodings work, except non-UTF-8 bytes in `SQL_ASCII` databases, which end the live query.
- **Refused constructs:** Only a single `SELECT` is allowed. Kyber refuses non-deterministic or untrackable sources with a clear reason: clock functions (`now()`, `CURRENT_TIMESTAMP`, `'now'`/`'today'`/`'tomorrow'`/`'yesterday'` casts), `random()`, sequences, system catalogs, temporary tables, untracked [unlogged tables](../extension/README.md#unlogged-tables), and foreign tables (including inside views, SQL, or PL/pgSQL functions). Clock reads in untrusted languages (e.g., PL/Python) or runtime casts of text columns to `'now'` cannot be detected and will go stale silently.
- **Materialized views:** Treated as tables; live queries update on `REFRESH MATERIALIZED VIEW` (plain or `CONCURRENTLY`).

### Drizzle and Kysely

Wrap a Drizzle query with `live()` from `kybersql/drizzle` to receive rows mapped exactly as Drizzle returns them:

```ts
import { eq, placeholder } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { live } from "kybersql/drizzle";

const db = drizzle(sql, { schema });

await using open = await sql.watch(live(db.select().from(todos).where(eq(todos.done, false)).orderBy(todos.id)));
await using home = await sql.watch(live(db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } })));

const inList = db.select().from(todos).where(eq(todos.listId, placeholder("list"))).orderBy(todos.id);
await using mine = await sql.watch(live(inList, { placeholders: { list: 1 } }));
```

As with any `drizzle(sql)` instance, Drizzle configures the client to return dates/times as strings. Give queries expecting `Date` objects their own `kybersql` client.

Wrap a Kysely instance with `liveQueries(db)` from `kybersql/kysely` to watch Kysely selects with plugin mapping applied:

```ts
import { CamelCasePlugin, Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { live, liveQueries } from "kybersql/kysely";

const db = liveQueries(new Kysely<Database>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));

await using latest = await sql.watch(live(db.selectFrom("todos").select(["id", "listId"]).orderBy("id", "desc").limit(10)));
```

Optional peers: `drizzle-orm` 0.45.2–0.45.x or 1.0 release candidates, and `kysely` 0.28.17–0.29. You can install kybersql alongside a Drizzle 1.0 RC, but `kybersql/drizzle` still requires 0.45.

| | Watched | Refused |
| --- | --- | --- |
| Drizzle | `db.select()` (joins, set operations, `$with`, subqueries); `db.query.*.findMany` and `findFirst` | `db.$count()` (select `count()` instead), prepared queries (use `placeholders`), writes, `db.execute()`, Drizzle 1.0 |
| Kysely | Selects with `CamelCasePlugin`, `ParseJSONResultsPlugin`, and SQL-only plugins | Writes and other result-mapping plugins (build those from `liveQueries(db.withoutPlugins())`) |

### Effect

Pass an Effect SQL statement to `watch()` from `kybersql/effect` to stream its result, then each new result after a commit:

```ts
import { Effect, Stream } from "effect";
import { SqlClient } from "effect/sql";
import { watch } from "kybersql/effect";

const program = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;                            // @effect/sql-pg's
  // a Stream<ReadonlyArray<Todo>, SqlError, SqlClient>
  const todos = watch(sql<Todo>`select id, title from todos where owner = ${owner} order by id`);
  yield* Stream.runForEach(todos, (rows) => Effect.log(rows));
});

watch(listTodos, { owner: "ada" });                                  // a Standard Query, such as a Reylo import
```

It runs on the app's own `SqlClient`, with no second pool. Rows match what the same statement returns through Effect: an `int8` is a `bigint`, a `time` is its microseconds, and `transformResultNames` applies. Errors are Effect's `SqlError`, and interrupting the stream unsubscribes.

Optional peer version: `effect` 4.2.1 or later. These setups fail with an explicit error:

| Refused | Instead |
| --- | --- |
| `watch()` inside `sql.withTransaction` | Watch outside it |
| Another driver's `SqlClient` | `PgClient` from `@effect/sql-pg`, or [`kybersql/pglite/effect`](#offline) in a browser |
| A `PgClient` made with `types` | A client without custom codecs |
| `maxConnections: 1` | 2 or more, since the live queries' listener holds one connection |
| `regclass` and `record` columns | Select the `oid`, or the record's fields |
| A DateStyle other than ISO, or an IntervalStyle other than `postgres` | Postgres's defaults |

### Shared subscriptions

Within one client, `sse()`, `websocket()`, `.watch()`, and `.changes()` automatically deduplicate identical queries, parameters, and identities onto one server subscription:

```ts
// one per socket: one subscription and one JSON encoding for the room, however many sockets watch it
wss.on("connection", (socket) => {
  websocket(socket, sql, roomMessages, { room });
});

// or pass share: false on .watch() for an isolated subscription of its own
await sql.watch(roomMessages, { room }, { share: false });
```

Each watch handle keeps its own `data`, row objects, events, iterators, counters, and `close()`. Joining an already-running subscription starts from a result reflecting every commit prior to `.watch()` (like `sync()`). Deduplication matches SQL text, parameters, `sql.as()` identity, and decoder (Standard Query object, raw SQL + params, or Drizzle/Kysely columns + plugins). Handles with different `key` functions still share one subscription, so `key` must depend only on the row.

### Paging

Keep the newest slice of a large table live with `ORDER BY ... LIMIT`:

```ts
type Message = { id: number; body: string; sent_at: Date };
const newest = (rows: number) => sql<Message[]>`
  select id, body, sent_at from messages
  where room = ${room}
  order by sent_at desc, id desc
  limit ${rows}
`.watch();

let page = await newest(50);
```

Commits update the page incrementally on [the delta path](../docs/design.md#the-delta-path) and only rerun the query when a row leaves the page and needs a refill.

To expand the window, open the wider watch first, then close the old one:

```ts
const wider = await newest(100);
await page.close();
page = wider;
```

For keyset pagination, anchor the next page to the previous page's last row so it also stays incremental:

```ts
const last = page.data.at(-1)!;
const older = await sql<Message[]>`
  select id, body, sent_at from messages
  where room = ${room} and (sent_at, id) < (${last.sent_at}, ${last.id})
  order by sent_at desc, id desc
  limit 50
`.watch();
```

Queries using `OFFSET` work too, but rerun in full on every matching commit. Results cap at 100,000 rows and 8 MB by default; a superuser can raise `kyber.max_result_rows` and `kyber.max_result_bytes` ([settings](../docs/production.md#the-settings-to-know)).

### On a standby

From Postgres 16 onward, offload live queries to a physical standby (with Kyber installed there) while keeping all other queries on the primary:

```ts
const sql = postgres(primaryUrl, { watchUrl: standbyUrl });
```

Standby behavior:

- **Fresh initial snapshot:** New live queries wait for standby replay to reach the primary's current LSN so recent writes and DDL are visible immediately. If replay cannot catch up within 10 seconds, `.watch()` rejects with how far replay reached.
- **Read-your-writes:** `sync()` and `awaitTxId()` anchor on the primary and wait for the standby to replay that position (timing out if the standby stalls, while never returning an invalid state).
- **Failover and restarts:** Standby restarts, promotions, or lost slots trigger clean resubscription and resync rather than errors ([design.md](../docs/design.md#on-a-standby)).
- **Proxy routing:** If no `watchUrl` is set and the primary's startup reply includes `kyber.live = routed`, the driver opens live-query connections to the same URL with startup parameter `kyber.live = on` so a proxy can route them to a standby (omitted otherwise so poolers like PgBouncer never reject unknown startup params).

## Tests

Run the driver and live-query suite against a local cluster:

```sh
KYBER_PRELOAD=1 ../scripts/cluster.sh start "$(pg_config --bindir)" 56410                   # kyber installed for that Postgres first
psql -h 127.0.0.1 -p 56410 -U postgres -c "create extension kyber"
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56410/postgres nub run test                    # the driver and live queries
KYBER_ORACLE=20 KYBER_TEST_PG=… nub run test                                                # and the oracle, 20 rounds
node bench/bytes.ts                                                                         # what a live query sends (KYBER_BENCH_PG, KYBER_BENCH_WIDTH)
```

Live tests skip automatically when the database lacks the extension. Set `KYBER_TEST_BIN` and `KYBER_TEST_PORT` to also run `test/replica.test.ts` and `test/replicas.test.ts` on dedicated clusters.
