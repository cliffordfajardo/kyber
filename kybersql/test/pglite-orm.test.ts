// Drizzle and Kysely on a device (pglite/drizzle.ts, pglite/kysely.ts), awaited and live, held to what each does through its own
// postgres.js driver on a server.
import assert from "node:assert/strict";
import { and, asc, count, desc, eq, gt, relations, sql as d } from "drizzle-orm";
import * as c from "drizzle-orm/pg-core";
import { drizzle as onServer, type PostgresJsDatabase } from "drizzle-orm/postgres-js";
import { CamelCasePlugin, type Generated, Kysely, sql as k } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { live as liveDrizzle } from "../src/drizzle.ts";
import { postgres } from "../src/index.ts";
import { live as liveKysely, liveQueries } from "../src/kysely.ts";
import { drizzle } from "../src/pglite/drizzle.ts";
import { dialect } from "../src/pglite/kysely.ts";
import { sleep } from "./helpers.ts";
import { tabs } from "./pglite-browser.ts";
import { list, until, url, type World, worldOf } from "./pglite-server.ts";

const DATABASE = "kyber_test_pglite_orm";
const { live, dir } = await worldOf(DATABASE);

const lists = c.pgTable("lists", { id: c.uuid().primaryKey().defaultRandom(), owner: c.text(), title: c.text().notNull(), shared: c.boolean() });
const todos = c.pgTable("todos", { id: c.uuid().primaryKey().defaultRandom(), listId: c.uuid("list_id").notNull(), title: c.text().notNull(), done: c.boolean().notNull().default(false) });
const schema = { lists, todos, ofList: relations(lists, ({ many }) => ({ todos: many(todos) })), ofTodo: relations(todos, ({ one }) => ({ list: one(lists, { fields: [todos.listId], references: [lists.id] }) })) };

interface Database {
  todos: { id: Generated<string>; list_id: string; title: string; done: Generated<boolean> };
}

const kinds = c.pgTable("kinds", {
  id: c.integer().primaryKey(), stamp: c.timestamp(), zoned: c.timestamp({ mode: "string", withTimezone: true }), day: c.date(), dayDate: c.date("day_date", { mode: "date" }), time: c.time(), span: c.interval(),
  stamps: c.timestamp().array(), days: c.date().array(), doc: c.jsonb(), docs: c.json().array(), exact: c.numeric(), exacts: c.numeric().array(), big: c.bigint({ mode: "bigint" }), long: c.bigint({ mode: "number" }),
  float: c.doublePrecision(), words: c.text().array(), ok: c.boolean(), key: c.uuid(), point: c.point(),
});
const KINDS = `create table kinds (id int primary key, stamp timestamp, zoned timestamptz, day date, day_date date, time time, span interval, stamps timestamp[], days date[],
  doc jsonb, docs json[], exact numeric, exacts numeric[], big int8, long int8, float float8, words text[], ok bool, key uuid, point point)`;
const ROWS: (typeof kinds.$inferInsert)[] = [
  {
    id: 1, stamp: new Date(1.7e12), zoned: "2026-03-04 05:06:07+00", day: "0044-03-15", dayDate: new Date("2024-02-29"), time: "01:02:03", span: "1 day 02:03:04", stamps: [new Date(0), new Date(1e12)], days: ["2024-01-01"],
    doc: { a: [1, "x", null], é: true }, docs: [{ x: 1 }, [2]], exact: "12345678901234567890.123", exacts: ["1.10", "2"], big: 2n ** 62n, long: Number.MAX_SAFE_INTEGER, float: 0.1, words: ["a,b", '"', "null", "", "\\"], ok: false,
    key: "6f2c1c1e-98b1-4e04-aba8-38f5b68f92e8", point: [1.5, -2],
  },
  { id: 2 }, { id: 3, doc: "text", words: [], docs: [] }, { id: 4, doc: 5 }, { id: 5, doc: [1, 2] }, { id: 6, doc: '{"a":1}' }, { id: 7, doc: false },
];

/** The table on a device and on a server, and a server's client of its own, since Drizzle sets how the one it is given reads dates. */
async function kindsOf(w: World) {
  const ada = w.device("ada");
  await ada.sync();
  const server = () => postgres(Object.assign(new URL(url!), { pathname: `/${DATABASE}` }).href, { max: 2, onnotice() {} });
  await ada.unsafe(KINDS);
  await w.sql.unsafe(`drop table if exists kinds; ${KINDS}`);
  return { ada, server };
}
const caught = (e: any) => ({ name: e.name, message: e.message, code: e.code ?? e.cause?.code });

live("Drizzle writes, reads, watches and undoes on a device as it does on a server", async (w) => {
  const { ada, server } = await kindsOf(w);
  const srv = server();
  const run = async (db: PostgresJsDatabase<{ kinds: typeof kinds }>, sql: { watch: typeof ada.watch }) => {
    const inserted = await db.insert(kinds).values(ROWS).returning();
    await using all = await sql.watch(liveDrizzle(db.select().from(kinds).orderBy(kinds.id)));
    await using many = await sql.watch(liveDrizzle(db.query.kinds.findMany({ orderBy: kinds.id })));
    await using first = await sql.watch(liveDrizzle(db.query.kinds.findFirst({ where: eq(kinds.id, 1) })));
    await using none = await sql.watch(liveDrizzle(db.query.kinds.findFirst({ where: eq(kinds.id, 0) })));
    const watched = structuredClone([all.data, many.data, first.data, none.data]);
    assert.deepEqual(watched, [inserted, inserted, inserted[0], undefined]);
    return {
      inserted,
      byDate: await db.select({ id: kinds.id, stamp: kinds.stamp }).from(kinds).where(eq(kinds.stamp, ROWS[0]!.stamp!)),
      updated: await db.update(kinds).set({ doc: { z: [1] }, stamps: [new Date(5)] }).where(eq(kinds.id, 2)).returning({ doc: kinds.doc, stamps: kinds.stamps }),
      prepared: await db.select().from(kinds).where(eq(kinds.id, d.placeholder("id"))).prepare("by_id").execute({ id: 3 }),
      expression: await db.select({ n: count(), last: d<string>`max(${kinds.stamp})` }).from(kinds),
      count: await db.$count(kinds, gt(kinds.id, 2)),
      executed: [...(await db.execute(d`select 1 as one, ${"x"}::text as two`))],
      nested: await db.transaction(async (tx) => {
        await tx.delete(kinds).where(eq(kinds.id, 5));
        const inner = await tx.transaction(async (tx) => (await tx.delete(kinds), Promise.reject(new Error("inner")))).catch(caught);
        return [inner, await tx.$count(kinds)];
      }, { isolationLevel: "serializable" }),
      rolledBack: await db.transaction(async (tx) => (await tx.delete(kinds), tx.rollback())).catch(caught),
      failed: await db.insert(kinds).values({ id: 1 }).catch(caught),
      left: await db.$count(kinds),
    };
  };
  const theirs = await run(onServer(srv, { schema: { kinds } }), srv as never);
  await srv.end();
  assert.deepEqual(await run(drizzle(ada, { schema: { kinds } }), ada), theirs);
  assert.equal(theirs.left, ROWS.length - 1);
  // On a server Drizzle changes how the client it is given reads a date.
  assert.ok((await ada`select stamp from kinds where id = 1`)[0]!.stamp instanceof Date);
});

live("Kysely writes, reads, watches and undoes on a device as it does on a server", async (w) => {
  const { ada, server } = await kindsOf(w);
  const srv = server();
  const run = async (db: Kysely<any>, sql: { watch: typeof ada.watch }) => {
    const { doc, docs, ...plain } = ROWS[0]!;
    const row = Object.fromEntries(Object.entries(plain).filter(([name]) => name !== "point"));
    const camel = db.withPlugin(new CamelCasePlugin());
    const inserted = await camel.insertInto("kinds").values([{ ...row, doc: JSON.stringify(doc) }, { id: 2 }, { id: 3 }] as any).executeTakeFirstOrThrow();
    const read = await camel.selectFrom("kinds").selectAll().orderBy("id").execute();
    await using watched = await sql.watch(liveKysely(liveQueries(camel).selectFrom("kinds").selectAll().orderBy("id")));
    assert.deepEqual(structuredClone(watched.data), structuredClone(read));
    const undone = await db.transaction().execute(async (tx) => (await tx.deleteFrom("kinds").execute(), await tx.selectFrom("nowhere").selectAll().execute())).catch(caught);
    const tx = await db.startTransaction().setIsolationLevel("repeatable read").setAccessMode("read write").execute();
    const deleted = await tx.deleteFrom("kinds").where("id", "=", 3).executeTakeFirstOrThrow();
    const point = await tx.savepoint("one").execute();
    const failed = await point.selectFrom("nowhere").selectAll().execute().catch(caught);
    await point.rollbackToSavepoint("one").execute();
    const level = await k<{ transaction_isolation: string }>`show transaction_isolation`.execute(tx);
    await tx.commit().execute();
    const updated = await db.updateTable("kinds").set({ ok: true }).executeTakeFirstOrThrow();
    const tables = (await db.introspection.getTables()).find((t) => t.name === "kinds")!.columns.map((x) => [x.name, x.dataType]);
    return { inserted, read, undone, deleted, failed, level: level.rows, updated, tables };
  };
  const theirs = await run(new Kysely({ dialect: new PostgresJSDialect({ postgres: srv }) }), srv as never);
  await srv.end();
  const db = new Kysely({ dialect: dialect(ada) });
  assert.deepEqual(await run(db, ada), theirs);
  assert.equal(theirs.updated.numUpdatedRows, 2n);
  await db.destroy();
  assert.equal((await ada`select from kinds`).length, 2);
});

live("an ORM's live query tells its changes in the ORM's rows, and one value as one", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada, false);
  const db = drizzle(ada, { schema });
  const told: unknown[] = [];
  const text = ada.watch(liveDrizzle(db.select({ name: todos.title, isDone: todos.done }).from(todos).where(eq(todos.listId, id)).orderBy(todos.title)), {
    key: (t) => t.name,
    onAdded: (e) => told.push(["added", e.row, e.key]),
    onChanged: (e) => told.push(["changed", e.previous.isDone, e.row.isDone]),
    onRemoved: (e) => told.push(["removed", e.row.name]),
  });
  await using rows = await text;
  const values: (string | undefined)[] = [];
  await using last = await ada.watch(liveDrizzle(db.query.todos.findFirst({ orderBy: desc(todos.title), with: { list: true } })), { onChanged: (e) => values.push(e.previous?.title), onValue: (t) => values.push(t?.list.title) });
  assert.deepEqual([rows.data, last.data], [[], undefined]);
  await db.insert(todos).values({ listId: id, title: "a" });
  await until("added", () => told.length === 1 && values.length === 2);
  const [row] = rows.data;
  await db.insert(todos).values({ listId: id, title: "A before" });
  await until("another", () => told.length === 2);
  assert.ok(rows.data.includes(row!), "a row that did not change is the object it was");
  // What changes nothing of the value is not told.
  await db.update(todos).set({ done: true }).where(eq(todos.title, "A before"));
  await until("changed", () => told.length === 3);
  await db.delete(todos).where(eq(todos.title, "a"));
  await until("removed", () => told.length === 4 && values.length === 4);
  assert.deepEqual(told, [["added", { name: "a", isDone: false }, "a"], ["added", { name: "A before", isDone: false }, "A before"], ["changed", false, true], ["removed", "a"]]);
  assert.deepEqual(values, [undefined, "home", "a", "home"]);
  await assert.rejects(ada.watch({ "~kybersql": { version: 2 } } as never), /another copy of kybersql/);
  assert.throws(() => liveDrizzle(db.insert(todos).values({ listId: id, title: "x" }) as never), /not an insert/);
});

live("two tabs write through Drizzle and Kysely with no network, their transactions apart, and the server has each once", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one, false);
    await one.sync();
    await two`select from lists`;
    const [db, kysely] = [drizzle(one), new Kysely<Database>({ dialect: dialect(two) })];
    await using seen = await one.watch(liveDrizzle(db.select({ title: todos.title }).from(todos).where(and(eq(todos.listId, id), eq(todos.done, true))).orderBy(asc(todos.title))));
    await using also = await two.watch(liveKysely(liveQueries(kysely).selectFrom("todos").select("title").where("done", "=", true).orderBy("title")));
    w.offline();
    const failure = new Error("undone");
    const wrote = await Promise.allSettled(
      Array.from({ length: 24 }, (_, i) =>
        i % 2
          ? db.transaction(async (tx) => {
              const [made] = await tx.insert(todos).values({ listId: id, title: `t${i}` }).returning();
              await sleep(i % 5);
              await tx.update(todos).set({ done: true }).where(eq(todos.id, made!.id));
              if (i % 3 === 0) throw failure;
            })
          : kysely.transaction().execute(async (tx) => {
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
