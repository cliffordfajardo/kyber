// Where code written for `kybersql` runs on a device: each of these does there what it does on a server, or says why not.
import assert from "node:assert/strict";
import { after, mock, test } from "node:test";
import { postgres, type RefusedWrite, type PgliteSql, type Sql } from "../src/pglite/index.ts";
import { sleep } from "./helpers.ts";
import { list, titles, until, type World, worldOf } from "./pglite-server.ts";

const { live, dir } = await worldOf("kyber_test_pglite_parity");
const warn = mock.method(console, "warn", () => {});
after(() => warn.mock.restore());
const warnings = (like: RegExp) => warn.mock.calls.filter((c) => like.test(String(c.arguments[0]))).length;

/** The same client twice, by what both have: on the server as the user, and on a device of theirs. */
const both = (w: World): [name: string, sql: Sql][] => [["server", w.as("ada")], ["device", w.device("ada")]];

live("a live query's sync() waits for what the server had", async (w) => {
  for (const [name, sql] of both(w)) {
    await using rows = await sql<{ title: string }[]>`select title from lists order by title`.watch();
    const before = rows.data.length;
    await w.sql`insert into lists (owner, title) values ('ada', ${name})`;
    await rows.sync();
    assert.equal(rows.data.length, before + 1, name);
  }
  const ada = w.device("ada");
  await using rows = await ada`select title from lists`.watch();
  await ada.sync();
  w.offline();
  await assert.rejects(rows.sync({ timeout: 100 }), { code: "SYNC_TIMEOUT" });
  await ada`insert into lists ${ada({ title: "offline" })}`;
  await until("it goes on with no network", () => rows.data.length === 3);
});

live("sync() is late by its own time, on a device still waiting for its tables or for a transaction", async (w) => {
  const ada = w.device("ada");
  await ada.sync();
  await ada.begin(async () => assert.rejects(ada.sync({ timeout: 100 }), { code: "SYNC_TIMEOUT" }));
  await ada.sync();
  w.offline();
  await assert.rejects(w.device("bob").sync({ timeout: 100 }), { code: "SYNC_TIMEOUT" });
});

live("a transaction and a savepoint run the queries their function returns", async (w) => {
  for (const [name, sql] of both(w)) {
    const id = await list(sql, false);
    const add = (s: any, title: string) => s`insert into todos ${s({ list_id: id, title: `${name} ${title}` })} returning title`;
    const [[a], inner] = await sql.begin((tx) => [add(tx, "a"), tx.savepoint((sp) => [add(sp, "b"), add(sp, "c")])]);
    assert.equal((a as any).title, `${name} a`);
    assert.deepEqual(inner.map(([row]: any) => row.title), [`${name} b`, `${name} c`]);
    assert.equal((await sql`select from todos where list_id = ${id}`).length, 3, name);
    await assert.rejects(sql.begin((tx) => tx.savepoint((sp) => [add(sp, "d"), sp`select 1 / 0`])), { code: "22012" });
    assert.equal((await sql`select from todos where list_id = ${id}`).length, 3, name);
  }
});

live("several statements in one text each have their result", async (w) => {
  for (const [name, sql] of both(w)) {
    const results = (await sql.unsafe("select 1 as a; select 2 as b, 3 as c")) as unknown as object[][];
    assert.deepEqual(results.map((r) => [...r]), [[{ a: 1 }], [{ b: 2, c: 3 }]], name);
    assert.deepEqual([...(await sql.unsafe("select 1 as a"))], [{ a: 1 }], name);
    assert.deepEqual((await sql.unsafe("select 1; show timezone; create temp table made (id int); insert into made values (1), (2); drop table made") as any).map((r: any) => r.count), [1, null, null, 2, null], name);
  }
});

live("what a handler throws, or its promise rejects with, ends the live query and reaches onError", async (w) => {
  for (const [name, sql] of both(w))
    for (const onValue of [() => { throw new Error("boom"); }, async () => { throw new Error("boom"); }]) {
      const errors: any[] = [];
      const rows = await sql`select title from lists`.watch({ onValue, onError: (e) => errors.push(e) });
      await list(sql);
      await until(`${name} hears`, () => errors.length > 0);
      assert.equal(errors[0].message, "boom");
      assert.equal(rows.status, "error");
      await sleep(50);
      assert.equal(errors.length, 1);
    }
});

live("sql.watch() takes text, with parameters and options, and no other client's query", async (w) => {
  const clients: [string, Sql, Sql][] = [["server", w.as("ada") as any, w.as("bob") as any], ["device", w.device("ada"), w.device("bob")]];
  for (const [name, ada, bob] of clients) {
    let heard = 0;
    await using one = await ada.watch<{ n: number }[]>("select $1::int as n", [7], {});
    await using two = await ada.watch<{ title: string }[]>("select title from lists", { onValue: () => heard++ });
    assert.deepEqual([...one.data], [{ n: 7 }], name);
    await list(ada);
    await until(`${name} is told`, () => heard === 1);
    assert.ok(two.data.length);
    await assert.rejects(bob.watch(ada`select title from lists`), { name: "TypeError", message: /that made it/ });
  }
  await assert.rejects(clients[1]![1].watch({} as any), TypeError);
});

live("a database is its user's alone, with no network to say so", async (w) => {
  const dataDir = dir();
  const ada = w.device("ada", { dataDir });
  await list(ada, false);
  await ada.sync();
  await ada.end();
  w.offline();
  const bob = w.device("bob", { dataDir });
  await assert.rejects(bob`select title from lists`.execute(), { code: "WRONG_USER" });
  assert.equal(bob.status.status, "error");
  await bob.end();
  const again = w.device("ada", { dataDir });
  assert.equal((await again`select title from lists`).length, 1);
});

live("a refused write is kept until a handler has heard of it", async (w) => {
  const dataDir = dir();
  const deaf = w.device("ada", { dataDir });
  const id = await list(deaf);
  await deaf.sync();
  await deaf`insert into lists ${deaf({ title: "not mine", owner: "bob" })}`;
  await deaf.sync();
  assert.equal(warnings(/refused a write to public\.lists/), 1);
  await deaf.end();

  const failing = w.device("ada", { dataDir, onRefused: () => new Promise(() => {}) });
  assert.deepEqual(await titles(failing), []);
  await failing.end();

  const refused: RefusedWrite[] = [];
  const hearing = w.device("ada", { dataDir, onRefused: (r) => refused.push(r) });
  await until("it is told", () => refused.length === 1);
  assert.equal(refused[0]!.writes[0]!.values!.title, "not mine");
  await hearing.sync();
  await hearing.end();
  const last = w.device("ada", { dataDir, onRefused: (r) => refused.push(r) });
  assert.equal((await last`select id from lists`)[0]!.id, id);
  await last.sync();
  assert.equal(refused.length, 1);
});

live("a conflict nobody hears of is warned of once", async (w) => {
  const [ada, bob] = [w.device("ada"), w.device("bob")];
  const id = await list(ada);
  await ada`insert into todos ${ada({ list_id: id, title: "one" })}`;
  await ada.sync();
  for (const n of [1, 2]) {
    await bob.sync();
    w.offline("bob");
    await bob`update todos set title = ${`bob ${n}`}`;
    await ada`update todos set title = ${`ada ${n}`}`;
    await ada.sync();
    w.online("bob");
    await bob.sync();
    await ada.sync();
    assert.deepEqual(await titles(ada), [`bob ${n}`]);
  }
  assert.equal(warnings(/replaced what someone else/), 1);
});

live("a statement on the outer sql that a transaction waits for is warned of", async (w) => {
  const ada = w.device("ada");
  await ada.sync();
  let outer!: Promise<unknown>;
  await ada.begin(async (tx) => {
    await tx`select 1`;
    outer = ada`select 1 as n`.execute();
    await until("it is said", () => warnings(/use the sql it gives you/) === 1);
  });
  assert.deepEqual([...((await outer) as any)], [{ n: 1 }]);
});

test("an option outside pglite, or one there is not, throws before a database is opened", () => {
  const make = (options: object) => () => postgres("https://app.example/sync", options as never);
  assert.throws(make({ user: "ada" }), { name: "TypeError", message: /Unknown option "user"\. Did you mean pglite\.user\?/ });
  assert.throws(make({ transform: postgres }), { name: "TypeError", message: /Unknown option "transform"/ });
  assert.throws(make({ pglite: { connect_timeout: 10 } }), { name: "TypeError", message: /Unknown option "pglite\.connect_timeout".*initialSyncTimeout/ });
  for (const none of [undefined, {}, { pglite: {} }, { pglite: { user: "" } }, { pglite: { user: undefined } }]) assert.throws(make(none as never), { name: "TypeError", message: /takes whose rows these are/ });
  // @ts-expect-error postgres.js's `user` is a database role
  assert.throws(() => postgres("https://app.example/sync", { user: "ada" }));
});
