// Drizzle on a device (pglite/drizzle.ts), awaited and live, held to what it does through its own postgres.js driver on a server.
import assert from "node:assert/strict";
import { and, asc, count, desc, eq, gt, relations, sql as d } from "drizzle-orm";
import * as c from "drizzle-orm/pg-core";
import { drizzle as onServer, type PostgresJsDatabase } from "drizzle-orm/postgres-js";
import { live } from "../src/drizzle.ts";
import { drizzle } from "../src/pglite/drizzle.ts";
import { sleep } from "./helpers.ts";
import { tabs } from "./pglite-browser.ts";
import { caught, kinds, kindsOf, ROWS } from "./pglite-kinds.ts";
import { list, until, worldOf } from "./pglite-server.ts";

const { live: test, dir } = await worldOf("kyber_test_pglite_drizzle");

const lists = c.pgTable("lists", { id: c.uuid().primaryKey().defaultRandom(), owner: c.text(), title: c.text().notNull(), shared: c.boolean() });
const todos = c.pgTable("todos", { id: c.uuid().primaryKey().defaultRandom(), listId: c.uuid("list_id").notNull(), title: c.text().notNull(), done: c.boolean().notNull().default(false) });
const schema = { lists, todos, ofList: relations(lists, ({ many }) => ({ todos: many(todos) })), ofTodo: relations(todos, ({ one }) => ({ list: one(lists, { fields: [todos.listId], references: [lists.id] }) })) };

test("Drizzle writes, reads, watches and undoes on a device as it does on a server", async (w) => {
  const { ada, server } = await kindsOf(w);
  const run = async (db: PostgresJsDatabase<{ kinds: typeof kinds }>, sql: { watch: typeof ada.watch }) => {
    const inserted = await db.insert(kinds).values(ROWS).returning();
    await using all = await sql.watch(live(db.select().from(kinds).orderBy(kinds.id)));
    await using many = await sql.watch(live(db.query.kinds.findMany({ orderBy: kinds.id })));
    await using first = await sql.watch(live(db.query.kinds.findFirst({ where: eq(kinds.id, 1) })));
    await using none = await sql.watch(live(db.query.kinds.findFirst({ where: eq(kinds.id, 0) })));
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
  const theirs = await run(onServer(server, { schema: { kinds } }), server as never);
  await server.end();
  assert.deepEqual(await run(drizzle(ada, { schema: { kinds } }), ada), theirs);
  assert.equal(theirs.left, ROWS.length - 1);
  // On a server Drizzle changes how the client it is given reads a date.
  assert.ok((await ada`select stamp from kinds where id = 1`)[0]!.stamp instanceof Date);
});

test("a live query tells its changes in Drizzle's rows, and one value as one", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada, false);
  const db = drizzle(ada, { schema });
  const told: unknown[] = [];
  const text = ada.watch(live(db.select({ name: todos.title, isDone: todos.done }).from(todos).where(eq(todos.listId, id)).orderBy(todos.title)), {
    key: (t) => t.name,
    onAdded: (e) => told.push(["added", e.row, e.key]),
    onChanged: (e) => told.push(["changed", e.previous.isDone, e.row.isDone]),
    onRemoved: (e) => told.push(["removed", e.row.name]),
  });
  await using rows = await text;
  const values: (string | undefined)[] = [];
  await using last = await ada.watch(live(db.query.todos.findFirst({ orderBy: desc(todos.title), with: { list: true } })), { onChanged: (e) => values.push(e.previous?.title), onValue: (t) => values.push(t?.list.title) });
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
  assert.throws(() => live(db.insert(todos).values({ listId: id, title: "x" }) as never), /not an insert/);
});

test("two tabs write through Drizzle with no network, their transactions apart, and the server has each once", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one, false);
    await one.sync();
    await two`select from lists`;
    const dbs = [one, two].map((sql) => drizzle(sql));
    const done = dbs[0]!.select({ title: todos.title }).from(todos).where(and(eq(todos.listId, id), eq(todos.done, true))).orderBy(asc(todos.title));
    await using seen = await one.watch(live(done));
    await using also = await two.watch(live(done));
    w.offline();
    const failure = new Error("undone");
    const wrote = await Promise.allSettled(
      Array.from({ length: 24 }, (_, i) =>
        dbs[i % 2]!.transaction(async (tx) => {
          const [made] = await tx.insert(todos).values({ listId: id, title: `t${i}` }).returning();
          await sleep(i % 5);
          await tx.update(todos).set({ done: true }).where(eq(todos.id, made!.id));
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
