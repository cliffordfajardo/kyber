// Functions an app writes once, with `Sql` from `kybersql/pglite`, do the same on its server as on a device.
import assert from "node:assert/strict";
import { test } from "node:test";
import { ConnectionError as ServerConnectionError, PostgresError as ServerError } from "../src/index.ts";
import { ConnectionError, type Fragment, PostgresError, type Sql, type TransactionSql } from "../src/pglite/index.ts";
import { list, url, World, worldOf } from "./pglite-server.ts";
import { liveSkip } from "./helpers.ts";

const { live } = await worldOf("kyber_test_pglite_shared");

type Todo = { id: string; list_id: string; title: string; done: boolean; created_at: Date };
type New = Pick<Todo, "list_id" | "title">;

const find = (sql: Sql, listId: string, and?: Fragment) => sql<Todo[]>`select * from todos where list_id = ${listId} and ${and ?? sql`true`} order by title`;
const add = (sql: Sql | TransactionSql, todo: New) => sql<Todo[]>`insert into todos ${sql(todo)} returning *`;
const finish = (sql: Sql, ids: string[]) => sql<Todo[]>`update todos set ${sql({ done: true, title: "unused" }, ["done"])} where id in ${sql(ids)} returning *`;
const addAll = (sql: Sql, todos: New[]) => sql.begin((tx) => todos.map((t) => add(tx, t)));
/** What an app does where a title may be refused: keep what came before. */
const addMost = (sql: Sql, todos: New[]) =>
  sql.begin(async (tx) => {
    let refused: string | undefined;
    for (const t of todos)
      await tx.savepoint("each", (sp) => add(sp, t)).catch((e) => {
        if (!(e instanceof PostgresError)) throw e;
        refused = `${e.code} ${e.constraint_name} ${e.table_name} ${e.schema_name}`;
      });
    return refused;
  });

live("one function reads, writes and follows on both", async (w) => {
  const story = async (sql: Sql) => {
    const id = await list(sql, false);
    const lengths: number[] = [];
    await using rows = await find(sql, id).watch({ key: (t) => t.id, onValue: (v) => lengths.push(v.length) });
    const [[a] = []] = await addAll(sql, [{ list_id: id, title: "a" }, { list_id: id, title: "b" }]);
    const refused = await addMost(sql, [{ list_id: id, title: "c" }, { list_id: id, title: "" }, { list_id: id, title: "d" }]);
    const done = await finish(sql, [a!.id]);
    await rows.sync();
    const first = rows.data[0]!;
    return {
      titles: rows.data.map((t) => t.title), date: first.created_at instanceof Date, done: first.done, refused, finished: done.count, last: lengths.at(-1),
      some: (await find(sql, id, sql`title > ${"b"}`)).map((t) => t.title),
      values: (await sql`select 1 as a, ${["x"]}::text[] as b`.values())[0],
      text: [...(await sql.unsafe<{ n: number }[]>("select $1::int as n", [7]))],
    };
  };
  const onServer = await story(w.as("ada"));
  assert.deepEqual(onServer, {
    titles: ["a", "b", "c", "d"], date: true, done: true, refused: "23514 todos_title_check todos public", finished: 1, last: 4, some: ["c", "d"], values: [1, ["x"]], text: [{ n: 7 }],
  });
  assert.deepEqual(await story(w.device("ada")), onServer);
});

live("a live query's data is one list, changed in place, and its handler is given a new one", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const id = await list(sql, false);
    await add(sql, { list_id: id, title: "a" });
    const values: unknown[] = [];
    await using rows = await find(sql, id).watch({ onValue: (v) => values.push(v) });
    const { data } = rows;
    const [first] = data;
    await add(sql, { list_id: id, title: "b" });
    await rows.sync();
    assert.ok(rows.data === data && data[0] === first && values.length === 1 && values[0] !== data);
    assert.deepEqual([data.length, rows.initialData.length, (values[0] as unknown[]).length], [2, 1, 2]);
  }
});

live("a transaction's result is what its function returned: a query's keeps its count, and a list's queries are each sent", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const id = await list(sql, false);
    const one = await sql.begin((tx) => add(tx, { list_id: id, title: "one" }));
    assert.deepEqual([one.count, one.command, one[0]!.title], [1, "INSERT", "one"]);
    const inner = await sql.begin((tx) => tx.savepoint((sp) => add(sp, { list_id: id, title: "two" })));
    assert.equal(inner.count, 1);
    assert.equal((await addAll(sql, [{ list_id: id, title: "three" }]))[0]!.count, 1);
  }
});

live("begin() in a transaction is a savepoint", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const id = await list(sql, false);
    await sql.begin(async (tx) => {
      await add(tx, { list_id: id, title: "kept" });
      await assert.rejects(tx.begin(async (inner) => (await add(inner, { list_id: id, title: "undone" }), await inner`select 1 / 0`)), { code: "22012" });
      await tx.begin((inner) => add(inner, { list_id: id, title: "kept too" }));
    });
    assert.deepEqual((await find(sql, id)).map((t) => t.title), ["kept", "kept too"]);
  }
});

live("an error of either client is one of this module's, and nothing else is", async (w) => {
  const [server, device] = [w.as("ada"), w.device("ada")];
  for (const sql of [server, device] as Sql[]) {
    const e = await sql`select nope`.catch((e: unknown) => e);
    assert.ok(e instanceof PostgresError && !(e instanceof ConnectionError));
    assert.equal(e.code, "42703");
  }
  assert.ok(new ServerConnectionError("lost") instanceof ConnectionError);
  assert.ok(!(new Error("x") instanceof PostgresError) && !({ name: "PostgresError" } instanceof PostgresError) && !((null as unknown) instanceof ConnectionError));
  assert.equal(new ServerError({ C: "23505", M: "taken", n: "todos_slug_key" }) instanceof PostgresError, true);
});

live("a promise, or a piece made with another client, is refused where a value goes", async (w) => {
  const [server, device] = [w.as("ada"), w.device("ada")];
  for (const piece of [server`1`, server({ a: 1 }), server("a"), Promise.resolve(1)] as any[]) await assert.rejects(device`select ${piece}`.execute(), { code: "NOT_A_VALUE" });
});

type Story = (tx: TransactionSql, todo: (title: string) => New) => unknown;
/** What a transaction gives, or the code or message it rejects with, and the titles it leaves. */
const ROLLBACKS: Record<string, [story: Story, gives: unknown, leaves: string[], mode?: string]> = {
  "undoes it all, and resolves": [async (tx, t) => (await add(tx, t("a")), await tx.rollback(), await tx.rollback(), { saved: false }), { saved: false }, []],
  "recovers from a failed query": [async (tx) => (await tx`select 1 / 0`.catch(() => {}), await tx.rollback(), "ok"), "ok", []],
  "leaves the error of what runs after it": [async (tx) => (await tx.rollback(), Promise.reject(new Error("mine"))), "mine", []],
  "refuses a later query, caught or not": [async (tx, t) => (await tx.rollback(), await add(tx, t("a")).catch(() => {})), "TRANSACTION_ROLLED_BACK", []],
  "refuses a later savepoint": [async (tx, t) => (await tx.rollback(), await tx.savepoint((sp) => add(sp, t("a")))), "TRANSACTION_ROLLED_BACK", []],
  "in a savepoint undoes that alone": [
    async (tx, t) => {
      await add(tx, t("a"));
      const inner = await tx.savepoint("one", async (sp) => (await add(sp, t("b")), await sp.rollback(), "undone"));
      await add(tx, t("c"));
      return inner;
    },
    "undone",
    ["a", "c"],
  ],
  "in a nested begin undoes that alone, and what it refuses fails that alone": [
    async (tx, t) => (await add(tx, t("a")), await tx.begin(async (inner) => (await inner.rollback(), await add(inner, t("b")))).catch((e) => e.code)),
    "TRANSACTION_ROLLED_BACK",
    ["a"],
  ],
  "of the outer, from a savepoint, undoes both": [async (tx, t) => (await tx.savepoint(async (sp) => (await add(sp, t("a")), await tx.rollback())), 1), 1, []],
  "of the outer refuses the savepoint's next query": [(tx, t) => tx.savepoint(async (sp) => (await tx.rollback(), await add(sp, t("a")))), "TRANSACTION_ROLLED_BACK", []],
};
const SCOPES: typeof ROLLBACKS = {
  "savepoints made at once are each kept": [async (tx, t) => (await Promise.all(["a", "b", "c"].map((x) => tx.savepoint((sp) => add(sp, t(x)))))).length, 3, ["a", "b", "c"]],
  "a savepoint's name is any text, and two may share one": [
    (tx, t) => tx.savepoint('a"b.c', async (sp) => (await add(sp, t("a")), await sp.savepoint('a"b.c', async (inner) => (await add(inner, t("b")), await inner.rollback())), 1)),
    1,
    ["a"],
  ],
  "the outer's query that fails in a savepoint fails the outer": [async (tx) => (await tx.savepoint(async () => await tx`select 1 / 0`).catch(() => {}), 1), "22012", []],
  "a value that is not one fails it, caught or not": [async (tx, t) => (await add(tx, t("a")), await tx`select ${undefined as any}`.catch(() => {}), 1), "UNDEFINED_VALUE", []],
  "a failure nobody waited for commits nothing": [(tx, t) => (add(tx, t("")).execute().catch(() => {}), 1), "TRANSACTION_ROLLED_BACK", []],
  "a nested begin takes the outer's mode, however it is written": [async (tx) => (await tx.begin("READ  only", (inner) => inner<{ n: number }[]>`select 1 as n`))[0]!.n, 1, [], "read only"],
  "a nested begin takes no other mode": [(tx) => tx.begin("read write", (inner) => inner`select 1`), "NESTED_TRANSACTION_MODE", [], "read only"],
  "a nested begin takes no mode where the outer has none": [(tx) => tx.begin("read only", (inner) => inner`select 1`), "NESTED_TRANSACTION_MODE", []],
  "a nested begin keeps the outer's mode": [(tx, t) => tx.begin((inner) => add(inner, t("a"))), "25006", [], "read only"],
};

for (const [about, stories] of [["rollback()", ROLLBACKS], ["a transaction", SCOPES]] as const)
  live(`${about} does the same on both`, async (w) => {
    await Promise.all(
      ([["server", w.as("ada")], ["device", w.device("ada")]] as [string, Sql][]).map(async ([client, sql]) => {
        for (const [name, [story, gives, leaves, mode = ""]] of Object.entries(stories)) {
          const id = await list(sql, false);
          const got = await sql.begin(mode, (tx) => story(tx, (title) => ({ list_id: id, title }))).catch((e) => e.code ?? e.message);
          assert.deepEqual([got, (await find(sql, id)).map((t) => t.title)], [gives, leaves], `${client}: ${name}`);
        }
      }),
    );
  });

live("a live query that writes is refused, before it has written", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const id = await list(sql, false);
    await add(sql, { list_id: id, title: "a" });
    const writes = [
      sql`with u as (update todos set title = title || 'x' where list_id = ${id} returning title) select * from u`,
      sql`insert into todos ${sql({ list_id: id, title: "b" })} returning title`,
      sql`select title from todos where list_id = ${id} for update`,
    ];
    for (const write of writes) await assert.rejects(write.watch(), { code: "25006", message: /^A live query cannot write: cannot execute .* in a read-only transaction$/ });
    assert.deepEqual((await find(sql, id)).map((t) => t.title), ["a"]);
    await using reads = await sql`with t as (select title from todos where list_id = ${id}) select * from t`.watch();
    assert.equal(reads.data.length, 1);
  }
});

live("a transaction that has ended sends nothing more", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const tx = await new Promise<TransactionSql>((is) => void sql.begin(async (tx) => is(tx)));
    await sql`select 1`;
    await assert.rejects(tx`select 1`.execute(), { code: "UNSAFE_TRANSACTION" });
  }
});

live("a statement that begins or ends a transaction is refused, and one in a transaction undoes it", async (w) => {
  for (const sql of [w.as("ada"), w.device("ada")] as Sql[]) {
    const id = await list(sql, false);
    for (const text of ["begin", "commit", "select 1; rollback"]) await assert.rejects(sql.unsafe(text).execute(), { code: "UNSAFE_TRANSACTION" });
    await assert.rejects(sql.begin(async (tx) => (await add(tx, { list_id: id, title: "a" }), await tx`commit`)), { name: "TypeError", message: /ends with its function/ });
    // Postgres's comments nest, and a line ends at a carriage return too.
    for (const text of ["/* a /* b */ c */ commit", "-- a\r commit", "select '/*'; commit -- */"]) await assert.rejects(sql.begin(async (tx) => (await add(tx, { list_id: id, title: "a" }), await tx.unsafe(text))), { name: "TypeError", message: /ends with its function/ }, text);
    await sql.begin(async (tx) => (await tx.unsafe("/* /* */ ; commit; */ select '; commit'"), await tx`savepoint one`, await add(tx, { list_id: id, title: "b" }), await tx`rollback to one`));
    assert.equal((await find(sql, id)).length, 0);
  }
});

live("what a device rolls back never reaches the server, and what it keeps does", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada, false);
  await ada.sync();
  await ada.begin(async (tx) => (await add(tx, { list_id: id, title: "gone" }), await tx.rollback()));
  await ada.begin(async (tx) => {
    await add(tx, { list_id: id, title: "kept" });
    await tx.savepoint(async (sp) => (await add(sp, { list_id: id, title: "gone too" }), await sp.rollback()));
  });
  await ada.sync();
  assert.equal(ada.status.unsent, 0);
  assert.deepEqual([...(await w.sql`select op, title from writes`)], [{ op: "INSERT", title: "kept" }]);
});

test("text sorts and a day begins on a device as on its server, whatever language and zone that has", { skip: await liveSkip(url) }, async () => {
  const w = await World.make(url!, "kyber_test_pglite_shared_locale", { made: "template template0 locale_provider icu icu_locale 'en'", zone: "Asia/Kolkata", more: 'alter table todos add bytes text collate "C";' });
  try {
    const words = ["b", "A", "a", "B", "é", "e", "_z", "10", "9", "Zed", "apple pie", "applesauce", "-x"];
    const story = async (sql: Sql) => {
      const id = await list(sql, false);
      await sql`insert into todos ${sql(words.map((title) => ({ list_id: id, title, bytes: title })))}`;
      // No zone named, so the session's: midnight there is 18:30 the day before in UTC.
      const [day] = await sql<{ due: Date; day: string }[]>`update todos set due = '2026-03-01 00:00' where list_id = ${id} and title = 'a' returning due, due::date::text as day`;
      const of = async (rows: PromiseLike<{ x: string }[]>) => (await rows).map((r) => r.x).join(" ");
      return {
        words: await of(sql<{ x: string }[]>`select title as x from todos where list_id = ${id} order by title`),
        bytes: await of(sql<{ x: string }[]>`select bytes as x from todos where list_id = ${id} order by bytes`),
        after: await of(sql<{ x: string }[]>`select title as x from todos where list_id = ${id} and title > 'b' order by title`),
        due: day!.due.toISOString(), day: day!.day, today: (await sql`select current_date::text as x`)[0]!.x, zone: (await sql`show timezone`)[0]!.TimeZone,
      };
    };
    const onServer = await story(w.as("ada"));
    assert.deepEqual([onServer.words, onServer.due, onServer.day, onServer.zone], ["_z -x 10 9 a A apple pie applesauce b B e é Zed", "2026-02-28T18:30:00.000Z", "2026-03-01", "Asia/Kolkata"]);
    assert.deepEqual(await story(w.device("ada")), onServer);
  } finally {
    await w.end();
  }
});
