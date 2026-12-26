// Kysely on a device (pglite/kysely.ts), awaited and live, held to what it does through kysely-postgres-js on a server.
import assert from "node:assert/strict";
import { CamelCasePlugin, type Generated, Kysely, sql as k } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { live, liveQueries } from "../src/kysely.ts";
import { dialect } from "../src/pglite/kysely.ts";
import { twoTabWrites } from "./pglite-browser.ts";
import { caught, columnTypesOf, ROWS } from "./pglite-column-types.ts";
import { worldOf } from "./pglite-server.ts";

const { live: test, dir } = await worldOf("kyber_test_pglite_kysely");

interface Database {
  todos: { id: Generated<string>; list_id: string; title: string; done: Generated<boolean> };
}

test("Kysely writes, reads, watches and undoes on a device as it does on a server", async (w) => {
  const { pgliteClient, serverClient } = await columnTypesOf(w);
  const run = async (db: Kysely<any>, sql: { watch: typeof pgliteClient.watch }) => {
    const { doc, docs, ...plain } = ROWS[0]!;
    const row = Object.fromEntries(Object.entries(plain).filter(([name]) => name !== "point"));
    const camel = db.withPlugin(new CamelCasePlugin());
    const inserted = await camel.insertInto("column_types").values([{ ...row, doc: JSON.stringify(doc) }, { id: 2 }, { id: 3 }] as any).executeTakeFirstOrThrow();
    const read = await camel.selectFrom("column_types").selectAll().orderBy("id").execute();
    await using watched = await sql.watch(live(liveQueries(camel).selectFrom("column_types").selectAll().orderBy("id")));
    assert.deepEqual(structuredClone(watched.data), structuredClone(read));
    const undone = await db.transaction().execute(async (tx) => (await tx.deleteFrom("column_types").execute(), await tx.selectFrom("nowhere").selectAll().execute())).catch(caught);
    const tx = await db.startTransaction().setIsolationLevel("repeatable read").setAccessMode("read write").execute();
    const deleted = await tx.deleteFrom("column_types").where("id", "=", 3).executeTakeFirstOrThrow();
    const point = await tx.savepoint("one").execute();
    const failed = await point.selectFrom("nowhere").selectAll().execute().catch(caught);
    await point.rollbackToSavepoint("one").execute();
    const level = await k<{ transaction_isolation: string }>`show transaction_isolation`.execute(tx);
    await tx.commit().execute();
    const updated = await db.updateTable("column_types").set({ ok: true }).executeTakeFirstOrThrow();
    const tables = (await db.introspection.getTables()).find((t) => t.name === "column_types")!.columns.map((x) => [x.name, x.dataType]);
    return { inserted, read, undone, deleted, failed, level: level.rows, updated, tables };
  };
  const theirs = await run(new Kysely({ dialect: new PostgresJSDialect({ postgres: serverClient }) }), serverClient as never);
  await serverClient.end();
  const db = new Kysely({ dialect: dialect(pgliteClient) });
  assert.deepEqual(await run(db, pgliteClient), theirs);
  assert.equal(theirs.updated.numUpdatedRows, 2n);
  await db.destroy();
  assert.equal((await pgliteClient`select from column_types`).length, 2);
});

test("two tabs write through Kysely with no network, their transactions apart, and the server has each once", (w) =>
  twoTabWrites(w, dir(), async (sql, listId) => {
    const db = new Kysely<Database>({ dialect: dialect(sql) });
    const seen = await sql.watch(live(liveQueries(db).selectFrom("todos").select("title").where("done", "=", true).orderBy("title")));
    return {
      add: (title, undo) =>
        db.transaction().execute(async (tx) => {
          const made = await tx.insertInto("todos").values({ list_id: listId, title }).returning("id").executeTakeFirstOrThrow();
          await undo();
          await tx.updateTable("todos").set({ done: true }).where("id", "=", made.id).execute();
        }),
      titles: () => seen.data.map((t) => t.title),
      close: () => seen.close(),
    };
  }));
