// Kysely on a device (pglite/kysely.ts), awaited and live, held to what it does through kysely-postgres-js on a server.
import assert from "node:assert/strict";
import { CamelCasePlugin, type Generated, Kysely, sql as k } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { live, liveQueries } from "../src/kysely.ts";
import { dialect } from "../src/pglite/kysely.ts";
import { sleep } from "./helpers.ts";
import { tabs } from "./pglite-browser.ts";
import { caught, columnTypesOf, ROWS } from "./pglite-column-types.ts";
import { list, until, worldOf } from "./pglite-server.ts";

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
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one, false);
    await one.sync();
    await two`select from lists`;
    const dbs = [one, two].map((sql) => new Kysely<Database>({ dialect: dialect(sql) }));
    const done = liveQueries(dbs[0]!).selectFrom("todos").select("title").where("done", "=", true).orderBy("title");
    await using seen = await one.watch(live(done));
    await using also = await two.watch(live(done));
    w.offline();
    const failure = new Error("undone");
    const wrote = await Promise.allSettled(
      Array.from({ length: 24 }, (_, i) =>
        dbs[i % 2]!.transaction().execute(async (tx) => {
          const made = await tx.insertInto("todos").values({ list_id: id, title: `t${i}` }).returning("id").executeTakeFirstOrThrow();
          await sleep(i % 5);
          await tx.updateTable("todos").set({ done: true }).where("id", "=", made.id).execute();
          if (i % 3 === 0) throw failure;
        }),
      ),
    );
    for (const r of wrote) if (r.status === "rejected") assert.equal(r.reason, failure);
    const kept = Array.from({ length: 24 }, (_, i) => i).filter((i) => i % 3).map((i) => `t${i}`).sort();
    await until("both tabs show them", () => [seen, also].every((l) => l.data.length === kept.length));
    assert.equal((await w.sql`select from todos`).length, 0);
    w.online();
    await one.sync();
    assert.deepEqual((await w.sql`select title from todos where done order by title collate "C"`).map((t) => t.title), kept);
    await w.sql`insert into todos (list_id, title, done) values (${id}, 'theirs', true)`;
    await until("and what the server adds", () => [seen, also].every((l) => l.data.at(-1)?.title === "theirs"));
  }));
