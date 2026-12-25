// Functions an app writes once, with `Sql` from `kybersql/pglite`, do the same on its server as on a device.
import assert from "node:assert/strict";
import { ConnectionError as ServerConnectionError, PostgresError as ServerError } from "../src/index.ts";
import { ConnectionError, type Fragment, PostgresError, type Sql, type TransactionSql } from "../src/pglite/index.ts";
import { list, worldOf } from "./pglite-server.ts";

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
