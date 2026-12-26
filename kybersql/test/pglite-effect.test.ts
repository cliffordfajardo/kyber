// Effect on a device (pglite/effect.ts), awaited and live, held to what the same program does through @effect/sql-pg on a server.
import assert from "node:assert/strict";
import { PgClient, PgTypes } from "@effect/sql-pg";
import { Deferred, Effect, Exit, Fiber, ManagedRuntime, Redacted, Result, Stream } from "effect";
import { SqlClient, SqlError, type Statement } from "effect/sql";
import { watch as onServer } from "../src/effect.ts";
import { layer, type LayerOptions, watch } from "../src/pglite/effect.ts";
import { type Connection, connection } from "../src/pglite/sql.ts";
import { comparable, EXPRESSIONS } from "./pglite-effect-types.ts";
import { sleep } from "./helpers.ts";
import { tabs } from "./pglite-browser.ts";
import { columnTypesOf } from "./pglite-column-types.ts";
import { list, until, url, type World, worldOf } from "./pglite-server.ts";

const { live: test, dir } = await worldOf("kyber_test_pglite_effect");

type Sql = SqlClient.SqlClient;
type Watch = <A extends object>(statement: Statement.Statement<A>) => Stream.Stream<ReadonlyArray<A>, SqlError.SqlError, Sql>;
/** A program of Effect's, given its client and the `watch()` that goes with it. */
type Program<A> = (sql: Sql, watch: Watch) => Effect.Effect<A, unknown, Sql>;

/** Runs a program on a device and on a server, over the same empty table, and gives what each made. */
async function both(w: World, options: LayerOptions = {}) {
  const { pgliteClient, serverClient } = await columnTypesOf(w);
  const [{ name }] = await serverClient<[{ name: string }]>`select current_database() as name`;
  for (const sql of [pgliteClient, serverClient as unknown as typeof pgliteClient]) await sql.unsafe("drop type if exists mood cascade; drop domain if exists posint; create type mood as enum ('happy', 'sad'); create domain posint as int4 check (value > 0)");
  await serverClient.end();
  const device = ManagedRuntime.make(layer(pgliteClient, options));
  const server = ManagedRuntime.make(PgClient.layer({ url: Redacted.make(Object.assign(new URL(url!), { pathname: `/${name}` }).href), ...options }));
  const on = async <A>(runtime: { runPromise: typeof device.runPromise }, program: Program<A>, watch: Watch) => comparable(await runtime.runPromise(Effect.flatMap(SqlClient.SqlClient, (sql) => program(sql, watch)).pipe(Effect.timeout("20 seconds"))));
  return {
    pgliteClient,
    device,
    onDevice: <A>(program: Program<A>) => on(device, program, watch) as Promise<A>,
    onServer: <A>(program: Program<A>) => on(server as never, program, onServer) as Promise<A>,
    async [Symbol.asyncDispose]() {
      await Promise.all([device.dispose(), server.dispose()]);
    },
  };
}

/** An error's parts that a program can branch on. */
const parts = (e: unknown) => (SqlError.isSqlError(e) ? { reason: e.reason._tag, code: (e.reason.cause as { code?: string } | undefined)?.code, constraint: (e.reason as { constraint?: string }).constraint } : e);
const failed = <A, R>(effect: Effect.Effect<A, unknown, R>) => effect.pipe(Effect.flip, Effect.map(parts));
const first = <A, E, R>(stream: Stream.Stream<A, E, R>) => Effect.map(Stream.runCollect(Stream.take(stream, 1)), (all) => all[0]!);

test("every type reads on a device as @effect/sql-pg reads it, awaited and live", async (w) => {
  await using on = await both(w);
  const select = (e: string) => `select ${e} as c`;
  const awaited: Program<unknown[]> = (sql) => Effect.forEach(EXPRESSIONS, (e) => sql.unsafe(select(e)));
  const right = await on.onServer(awaited);
  const device = await on.onDevice(awaited);
  const live = await on.onDevice((sql, watch) => Effect.forEach(EXPRESSIONS, (e) => first(watch(sql.unsafe(select(e))))));
  EXPRESSIONS.forEach((e, i) => (assert.deepStrictEqual(device[i], right[i], e), assert.deepStrictEqual(live[i], right[i], `${e}, live`)));
});

test("a parameter is on a device what @effect/sql-pg binds it as, and one it refuses is refused", async (w) => {
  await using on = await both(w);
  const at = new Date("2026-12-15T10:00:00.123Z");
  const early = new Date(at);
  early.setUTCFullYear(-43);
  const span = { months: 1, days: -2, microseconds: 3n };
  const range = { lower: 1, upper: 5, lowerInclusive: true, upperInclusive: false, empty: false };
  const params: [value: unknown, cast?: string][] = [
    [7], [-(2 ** 31)], [2 ** 31], [2 ** 40], [2 ** 60], [1.5], [-0], [NaN], [Infinity], [10n], [true], [at], [early], [new Date("+012026-01-01T00:00:00Z")], [new Uint8Array([0, 255])], [new Int8Array([1, -1])], [span],
    [null, "text"], [undefined, "int"], ["7"], ["7", "int"], ['{"k":1}', "jsonb"], ['"x"', "json"], ["null", "jsonb"],
    [["a", 'b "c"', "\\", "NULL", null], "text[]"], [[1, null, 2]], [[1, undefined]], [[true]], [[at]], [[span]], [[1n]], [[], "int[]"], [[1, 1.5]], [[1, "x"]], [[[1, 2]]], [{ a: 1 }], [[{ a: 1 }]],
    [PgTypes.text("hi")], [PgTypes.text(null)], [PgTypes.int2(1)], [PgTypes.uuid("6f2c1c1e-98b1-4e04-aba8-38f5b68f92e8")], [PgTypes.jsonb({ k: [1, "x"] })], [PgTypes.jsonb("x")], [PgTypes.json(null)], [PgTypes.float8(-0)], [PgTypes.numeric("1.50")],
    [PgTypes.date("2026-01-01")], [PgTypes.date("0000-01-01")], [PgTypes.date("-0043-03-15")], [PgTypes.date("infinity")], [PgTypes.timestamp(1700000000123.5)], [new Date("0000-06-15T10:00:00Z")], [PgTypes.daterange({ ...range, lower: "0000-01-01", upper: "0001-01-01" })], [Result.getOrThrow(PgTypes.array([[range]], PgTypes.OID.int4multirange))], [PgTypes.jsonb(undefined)], [PgTypes.text(undefined as never)], [PgTypes.timestamptz(-1.0005)], [PgTypes.time(36_000_123_456n)], [PgTypes.timestamp(at)], [PgTypes.timestamptz(at.getTime())], [PgTypes.timestamptz(-Infinity)], [PgTypes.interval(span)], [PgTypes.bytea(new Uint8Array([1]))],
    [PgTypes.int4range(range)], [PgTypes.int4range({ ...range, lower: null })], [PgTypes.tstzrange({ ...range, lower: at, upper: Infinity })], [PgTypes.int4multirange([range, { ...range, lower: 7, upper: 9 }])], [PgTypes.int4multirange([])],
    [[PgTypes.text("a"), "b"]], [[PgTypes.uuid("6f2c1c1e-98b1-4e04-aba8-38f5b68f92e8")]], [[PgTypes.jsonb({ k: 1 })]],
  ];
  const program: Program<unknown[]> = (sql) =>
    Effect.forEach(params, ([value, cast]) => {
      const p = cast ? `$1::${cast}` : "$1";
      return sql.unsafe(`select ${p} as value, pg_typeof(${p})::text as type`, [value]).pipe(Effect.catch(() => Effect.succeed("refused")));
    });
  const [device, server] = [await on.onDevice(program), await on.onServer(program)];
  params.forEach(([value, cast], i) => assert.deepStrictEqual(device[i], server[i], `${typeof value === "object" ? JSON.stringify(value, (_, v) => (typeof v === "bigint" ? `${v}n` : v)) : String(value)} ${cast ?? ""}`));
  assert.ok(server.includes("refused"));
});

test("Effect writes, fails, nests its transactions and batches on a device as on a server", async (w) => {
  await using on = await both(w);
  const program: Program<unknown[]> = (sql, watch) =>
    Effect.gen(function* () {
      const add = (id: number) => sql`insert into column_types ${sql.insert({ id })}`;
      const nowhere = sql`select * from nowhere`;
      const out: unknown[] = [
        yield* sql`insert into column_types ${sql.insert([{ id: 1, long: 5n, doc: '{"k":1}' }, { id: 2, long: null, doc: "[]" }]).returning("*")}`,
        yield* sql`update column_types set ${sql.update({ id: 1, ok: true }, ["id"])} where id = 1 returning id, ok`,
        yield* sql`select id from column_types where ${sql.in("id", [1, 2])} order by id`.values,
        yield* sql`update column_types set ok = false where id = 2`.raw.pipe(Effect.map((r: any) => [r.command, r.rowCount, r.rows])),
        yield* sql`select id from column_types where id = 1`.raw.pipe(Effect.map((r: any) => [r.fields[0].name, r.fields[0].dataTypeId])),
        yield* failed(add(1)),
        yield* failed(nowhere),
        yield* failed(sql`select id / 0 from column_types`),
      ];
      out.push(yield* failed(sql.withTransaction(Effect.andThen(add(3), Effect.fail("undone")))));
      out.push(
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              yield* add(4);
              const inner = yield* failed(sql.withTransaction(Effect.andThen(add(5), nowhere)));
              const nested = yield* sql.withTransaction(sql`insert into column_types (id) values (6) returning id`);
              return [inner, nested, yield* sql`show transaction_isolation`, yield* sql`show transaction_read_only`];
            }),
          )
          .pipe(Effect.provideService(SqlClient.BeginTransaction, "BEGIN ISOLATION LEVEL SERIALIZABLE, READ WRITE")),
      );
      out.push(yield* failed(sql.withTransaction(add(7)).pipe(Effect.provideService(SqlClient.BeginTransaction, "BEGIN READ ONLY"))));
      // Its failure is caught, but nothing after it can commit.
      out.push(yield* sql.withTransaction(Effect.andThen(add(8), Effect.ignore(nowhere))).pipe(Effect.flip, Effect.map((e) => SqlError.isSqlError(e) && e.reason._tag)));
      out.push(yield* sql.batch([add(9), sql`select id from column_types where id = 9`]));
      out.push(yield* failed(sql.batch([add(10), add(10)])));
      out.push(yield* sql.batch([sql`select set_config('app.org', 'acme', true)`, sql`select current_setting('app.org') as org`]));
      out.push(yield* failed(sql.withTransaction(Effect.andThen(sql.batch([add(11)]), Effect.fail("undone")))));
      // A statement that cannot be sent keeps the whole batch back, and what failed was only the batch.
      const invalid = sql.batch([add(12), sql`select ${new Date(NaN)}`]);
      out.push(yield* sql.withTransaction(Effect.andThen(Effect.ignore(invalid), add(13))).pipe(Effect.exit, Effect.map(Exit.isSuccess)));
      // So is a value that is none of the type it names, in a batch or alone.
      let id = 20;
      for (const value of [PgTypes.int2(32768), PgTypes.uuid("nope"), [PgTypes.date("2026-13-01")]])
        for (const wrong of [sql.batch([add(12), sql`select ${value as never}`]), sql`select ${value as never}`])
          out.push(yield* sql.withTransaction(Effect.andThen(Effect.ignore(wrong as Effect.Effect<unknown, SqlError.SqlError>), add(id++))).pipe(Effect.exit, Effect.map(Exit.isSuccess)));
      out.push(yield* sql.withTransaction(sql`show transaction_read_only`).pipe(Effect.provideService(SqlClient.BeginTransaction, "BEGIN READ\nONLY")));
      out.push(yield* Stream.runCollect(sql`select id from column_types order by id`.stream));
      out.push(Exit.hasDies(yield* Effect.exit(sql.withTransaction(first(watch(sql`select id from column_types`))))));
      return out;
    });
  assert.deepStrictEqual(await on.onDevice(program), await on.onServer(program));
});

test("names are transformed on a device as on a server, awaited and live", async (w) => {
  const options = { transformResultNames: (s: string) => s.replace(/_(\w)/g, (_, c: string) => c.toUpperCase()), transformQueryNames: (s: string) => s.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`) };
  for (const transformJson of [true, false]) {
    await using on = await both(w, { ...options, transformJson });
    const program: Program<unknown> = (sql) =>
      Effect.gen(function* () {
        yield* sql`insert into column_types ${sql.insert({ id: 1, dayDate: "2026-01-01", doc: '{"inner_key": 1}' })}`;
        return [yield* sql`select id, day_date, doc from column_types`, yield* sql.withoutTransforms()`select day_date from column_types`];
      });
    const device = await on.onDevice(program);
    assert.deepStrictEqual(device, await on.onServer(program));
    assert.deepStrictEqual(await on.onDevice((sql, watch) => first(watch(sql`select id, day_date, doc from column_types`))), (device as unknown[])[0]);
  }
});

test("a statement cannot end the transaction it is in, and its mode is a mode alone", async (w) => {
  await using on = await both(w);
  await on.onDevice((sql) =>
    Effect.gen(function* () {
      const add = sql`insert into column_types (id) values (1)`;
      for (const end of ["ROLLBACK", "ROLLBACK -- kybersql", "COMMIT", "select 1; commit"]) assert.ok(SqlError.isSqlError(yield* Effect.flip(sql.withTransaction(Effect.gen(function* () {
        yield* Effect.ignore(sql.unsafe(end).unprepared);
        yield* add;
        yield* sql`select * from nowhere`;
      })))));
      yield* sql.withTransaction(Effect.ignore(sql.batch([add, sql.unsafe("commit")])));
      // Interrupted, it is whole or undone all the same.
      const three = sql.batch([1, 2, 3].map((id) => sql`insert into column_types (id) values (${id})`));
      yield* sql.withTransaction(Effect.andThen(Effect.ignore(Effect.timeout(three, 0)), sql`select 1`));
      assert.ok([0, 3].includes((yield* sql`select id from column_types`).length));
      yield* sql`delete from column_types`;
      assert.ok(SqlError.isSqlError(yield* Effect.flip(sql.withTransaction(add).pipe(Effect.provideService(SqlClient.BeginTransaction, "BEGIN READ WRITE; COMMIT")))));
      assert.deepEqual(yield* sql`select id from column_types`, []);
    }),
  );
});

test("what a device cannot do fails with the reason", async (w) => {
  await using on = await both(w);
  const reason = (e: unknown) => String((e as SqlError.SqlError).reason?.message ?? e);
  await on.onDevice((sql, watch) =>
    Effect.gen(function* () {
      assert.match(reason(yield* Effect.flip(Effect.scoped(sql.reserve))), /one connection/);
      assert.match(reason(yield* Effect.flip(sql`select 'column_types'::regclass as c`)), /column "c" is of type/);
      assert.match(reason(yield* Effect.flip(sql`select array[[1, 2], [3, 4]] as c`)), /./);
      assert.match(reason(yield* Effect.flip(first(watch(sql`insert into column_types (id) values (1) returning id`)))), /A live query cannot write/);
      assert.match(String(yield* Effect.exit(first(onServer(sql`select 1`)))), /pglite/);
    }),
  );
  await assert.rejects(on.onServer((sql) => first(watch(sql`select 1`))), /on a server, watch\(\) is kybersql\/effect's/);
});

test("a wait for the device ends when its fiber does, and leaves nothing open", async (w) => {
  await using on = await both(w);
  const { pgliteClient, device } = on;
  const add = (id: number) => (sql: Sql) => sql`insert into column_types (id) values (${id})`;
  const ids = async () => (await pgliteClient<{ id: number }[]>`select id from column_types order by id`).map((r) => r.id);
  const run = (program: (sql: Sql) => Effect.Effect<unknown, unknown, Sql>) => device.runFork(Effect.flatMap(SqlClient.SqlClient, program));
  const started = Date.now();
  const shown: unknown[] = [];
  await pgliteClient.unsafe("create sequence sent");
  // What becomes of the live query itself, once it is its turn.
  const own = (pgliteClient as unknown as { [connection]: Connection })[connection];
  const watching = own.watch;
  let opening: ReturnType<Connection["watch"]> | undefined;
  own.watch = (...args) => (opening = watching(...args));
  await pgliteClient.begin(async (tx) => {
    const waiting = [
      run((sql) => sql.withTransaction(add(1)(sql))),
      run((sql) => sql.batch([sql`select nextval('sent')`, add(2)(sql)])),
      run((sql) => Stream.runForEach(watch(sql`select id from column_types`), (rows) => Effect.sync(() => shown.push(rows)))),
    ];
    await sleep(50);
    for (const fiber of waiting) await Effect.runPromise(Fiber.interrupt(fiber));
    await tx`insert into column_types (id) values (3)`;
  });
  assert.ok(Date.now() - started < 3000);
  assert.deepEqual(await ids(), [3]);
  assert.deepEqual([...(await pgliteClient`select is_called from sent`)], [{ is_called: false }]);
  await assert.rejects(opening!, { name: "AbortError" });
  assert.deepEqual(shown, []);
  // An open one is undone.
  const opened = Deferred.makeUnsafe<void>();
  const open = run((sql) => sql.withTransaction(Effect.andThen(add(4)(sql), Effect.andThen(Deferred.succeed(opened, undefined), Effect.never))));
  await Effect.runPromise(Deferred.await(opened));
  await Effect.runPromise(Fiber.interrupt(open));
  assert.deepEqual(await ids(), [3]);
});

test("a transaction whose database went with another tab fails as a lost connection, and the next one works", (w) =>
  tabs(w, dir(), async (tab) => {
    const [leader, two] = [tab(), tab()];
    await leader.sync();
    await two`select from lists`;
    const b = ManagedRuntime.make(layer(two));
    const sql = await b.runPromise(SqlClient.SqlClient);
    const lost = sql.withTransaction(Effect.gen(function* () {
      yield* sql`select 1`;
      yield* Effect.promise(() => leader.end());
      yield* sql`select 1`;
    }));
    assert.deepEqual(await b.runPromise(failed(lost)), { reason: "ConnectionError", code: "CONNECTION_CLOSED", constraint: undefined });
    assert.equal((await b.runPromise(sql.withTransaction(sql`select 1 as n`))).length, 1);
    await b.dispose();
  }));

test("a transaction that went with another tab does not commit, though what told of it was caught", (w) =>
  tabs(w, dir(), async (tab) => {
    const [leader, two] = [tab(), tab()];
    const id = await list(leader);
    await two`select from lists`;
    const b = ManagedRuntime.make(layer(two));
    const sql = await b.runPromise(SqlClient.SqlClient);
    let told = false;
    const lost = sql.withTransaction(Effect.gen(function* () {
      yield* sql`insert into todos ${sql.insert({ list_id: id, title: "lost" })}`;
      yield* sql.afterCommit(Effect.sync(() => void (told = true)));
      yield* Effect.promise(() => leader.end());
      yield* Effect.ignore(sql`select 1`);
    }));
    assert.deepEqual(await b.runPromise(failed(lost)), { reason: "ConnectionError", code: "CONNECTION_CLOSED", constraint: undefined });
    assert.equal(told, false);
    assert.equal((await two`select from todos`).length, 0);
    await b.dispose();
  }));

test("a transaction that waits for one of another tab, which waits for it, times out, and both tabs go on", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    await one.sync();
    await two`select from lists`;
    const [a, b] = [ManagedRuntime.make(layer(one)), ManagedRuntime.make(layer(two))];
    const other = await b.runPromise(SqlClient.SqlClient);
    const program = Effect.flatMap(SqlClient.SqlClient, (sql) => sql.withTransaction(other.withTransaction(other`select 1`).pipe(Effect.timeout("100 millis"))));
    assert.equal((await a.runPromise(Effect.flip(program)))._tag, "TimeoutError");
    assert.equal((await two`select 1 as n`).length, 1);
    assert.equal((await b.runPromise(other.withTransaction(other`select 1 as n`))).length, 1);
    await a.dispose();
    await b.dispose();
  }));

test("two tabs write through Effect with no network, both show it live, and the server has each once", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one, false);
    await one.sync();
    await two`select from lists`;
    const runtimes = [one, two].map((sql) => ManagedRuntime.make(layer(sql)));
    const seen: string[][] = [[], []];
    const show = (i: number) =>
      Effect.flatMap(SqlClient.SqlClient, (sql) => Stream.runForEach(watch(sql<{ title: string }>`select title from todos order by title`), (rows) => Effect.sync(() => (seen[i] = rows.map((r) => r.title)))));
    const fibers = runtimes.map((runtime, i) => runtime.runFork(show(i)));
    w.offline();
    const add = (i: number) =>
      Effect.flatMap(SqlClient.SqlClient, (sql) => sql.withTransaction(Effect.andThen(sql`insert into todos ${sql.insert({ list_id: id, title: `t${i}` })}`, i % 3 ? Effect.void : Effect.fail("undone"))));
    const wrote = await Promise.all(Array.from({ length: 24 }, (_, i) => runtimes[i % 2]!.runPromiseExit(add(i))));
    const kept = wrote.flatMap((exit, i) => (Exit.isSuccess(exit) ? [`t${i}`] : [])).sort();
    assert.equal(kept.length, 16);
    await until("both tabs show them", () => seen.every((titles) => titles.length === kept.length));
    assert.equal((await w.sql`select from todos`).length, 0);
    w.online();
    await one.sync();
    assert.deepEqual((await w.sql`select title from todos order by title collate "C"`).map((t) => t.title), kept);
    await w.sql`insert into todos (list_id, title) values (${id}, 'theirs')`;
    await until("and what the server adds", () => seen.every((titles) => titles.at(-1) === "theirs"));
    for (const fiber of fibers) await Effect.runPromise(Fiber.interrupt(fiber));
    for (const runtime of runtimes) await runtime.dispose();
  }));
