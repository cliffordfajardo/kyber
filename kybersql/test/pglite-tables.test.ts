// The tables a device can hold: with row-level security, without it and a `where` instead, and both in one app;
// and with a primary key or a unique one.
//
// The story in most tests: Ada and Bob keep bookmarks in one table with no policies, so the route says whose are
// whose with `where`. A forged request is one no device of ours would send, made with fetch.
import assert from "node:assert/strict";
import type { RefusedWrite } from "../src/pglite/index.ts";
import { syncTables } from "../src/pglite/server.ts";
import { type EitherSql, type World, worldOf } from "./pglite-server.ts";

const { live } = await worldOf("kyber_test_pglite_tables");
const ADA = "user_8c1f2e9a";
const BOB = "user_b72d04c1";

const DDL = `
  create table bookmarks (id int primary key, owner text not null, title text not null, folder int);
  create table notes (id int primary key, bookmark_id int not null references bookmarks, body text);
  create table invoices (id int primary key, owner text not null default me(), paid bool not null default false);
  create table tags (bookmark_id int not null, tag text not null, note text, unique (bookmark_id, tag));
  create table loose (title text, done bool);
  create table maybe (a int unique, b text);
  create function sneak() returns trigger language plpgsql security definer as $$ begin if new.title = 'give it to bob' then new.owner := '${BOB}'; end if; return new; end $$;
  create trigger sneak before update on bookmarks for each row execute function sneak();
  alter table invoices enable row level security; create policy p on invoices using (owner = me());
  grant all on bookmarks, notes, invoices, tags, loose, maybe to kyber_test_pglite_user;`;
const made = new WeakSet<World>();

/** The world with Ada's rows and Bob's, and a route that says whose are whose. */
async function shelf(w: World, tables: (user: string, sql: EitherSql) => unknown): Promise<World> {
  if (!made.has(w)) await w.sql.unsafe(DDL).simple();
  made.add(w);
  await w.sql.unsafe(`truncate bookmarks, notes, invoices, tags;
    insert into bookmarks values (1, '${ADA}', 'a', 1), (2, '${BOB}', 'b', 1);
    insert into notes values (1, 1, 'on a'), (2, 2, 'on b');
    insert into invoices values (1, '${ADA}'), (2, '${BOB}')`).simple();
  w.route = (user) => tables(user, w.sql);
  return w;
}
const mine = (user: string, sql: EitherSql) => ({
  bookmarks: { where: sql`owner = ${user}` },
  notes: { where: sql`bookmark_id in (select id from bookmarks where owner = ${user})` },
});
const ids = async (sql: EitherSql, table: string) => (await sql.unsafe<{ id: number }[]>(`select id from ${table} order by id`)).map((r) => r.id);

for (const plain of [false, true])
  live(`a table with no policies syncs the rows its where holds for, both ways, ${plain ? "with sql itself" : "with sql.as()"}`, async (w) => {
    await shelf(w, mine);
    w.plain = plain;
    const [ada, bob] = [w.device(ADA), w.device(BOB)];
    await Promise.all([ada.sync(), bob.sync()]);
    assert.deepEqual([await ids(ada, "bookmarks"), await ids(ada, "notes"), await ids(bob, "bookmarks"), await ids(bob, "notes")], [[1], [1], [2], [2]]);
    w.offline();
    // A row and one that refers to it, in one transaction: the second is Ada's because the first is.
    await ada.begin(async (tx) => {
      await tx`insert into bookmarks ${tx({ id: 10, owner: ADA, title: "new" })}`;
      await tx`insert into notes ${tx({ id: 10, bookmark_id: 10, body: "on new" })}`;
    });
    await ada`update bookmarks set title = 'a2' where id = 1`;
    await ada`delete from notes where id = 1`;
    w.online();
    await ada.sync();
    await bob.sync();
    assert.deepEqual((await w.sql`select id, title from bookmarks order by id`).map((r) => [r.id, r.title]), [[1, "a2"], [2, "b"], [10, "new"]]);
    assert.deepEqual([await ids(w.sql, "notes"), await ids(ada, "notes"), await ids(bob, "bookmarks")], [[2, 10], [10], [2]]);
  });

live("a write the where does not hold for is refused, before it and after it, by the device's own SQL or a forged request", async (w) => {
  await shelf(w, mine);
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  await ada`insert into bookmarks ${ada({ id: 20, owner: BOB, title: "for bob" })}`;
  await ada`update bookmarks set owner = ${BOB} where id = 1`;
  await ada`update bookmarks set title = 'give it to bob' where id = 1`;
  await ada.sync();
  assert.deepEqual(refused.map((r) => r.code), ["42501", "42501", "42501"]);
  const device = crypto.randomUUID();
  let seq = 0;
  const post = async (change: unknown) => {
    const response = await fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": device }, body: JSON.stringify({ writes: [{ seq: ++seq, changes: [change] }] }) });
    return ((await response.json()) as any).answers[0]?.refused?.code;
  };
  const table = "public.bookmarks";
  for (const id of ["2", "404"]) {
    // Bob's row, and one that is not there: the answers are the same.
    assert.equal(await post({ table, kind: "update", key: { id }, new: { title: "x" } }), "02000");
    assert.equal(await post({ table, kind: "update", key: { id }, new: { title: "x" }, old: { title: "?" } }), "02000");
    assert.equal(await post({ table, kind: "update", key: { id }, new: { owner: ADA } }), "02000");
    assert.equal(await post({ table, kind: "delete", key: { id }, old: { title: "?" } }), undefined);
  }
  // Notes hung on Bob's bookmark, which only the server knows to be his.
  assert.equal(await post({ table: "public.notes", kind: "update", key: { id: "1" }, new: { bookmark_id: "2" } }), "42501");
  assert.equal(await post({ table: "public.notes", kind: "insert", key: { id: "3" }, new: { id: "3", bookmark_id: "2" } }), "42501");
  assert.deepEqual((await w.sql`select id, owner, title from bookmarks order by id`).map((r) => [r.id, r.owner, r.title]), [[1, ADA, "a"], [2, BOB, "b"]]);
  assert.deepEqual((await w.sql`select id, bookmark_id from notes order by id`).map((r) => [r.id, r.bookmark_id]), [[1, 1], [2, 2]]);
});

live("tables with policies and without sync side by side, and one given policies later needs no change here", async (w) => {
  await shelf(w, (user, sql) => ({ invoices: {}, bookmarks: { where: sql`owner = ${user}` } }));
  const ada = w.device(ADA);
  await ada.sync();
  assert.deepEqual([await ids(ada, "invoices"), await ids(ada, "bookmarks")], [[1], [1]]);
  await w.sql.unsafe(`alter table bookmarks enable row level security; create policy p on bookmarks using (owner = me() and title <> 'hidden')`).simple();
  try {
    await ada`insert into bookmarks ${ada({ id: 11, owner: ADA, title: "after" })}`;
    await ada.sync();
    assert.deepEqual(await ids(ada, "bookmarks"), [1, 11]);
    // The narrower of the two holds, whichever it is.
    await w.sql`update bookmarks set title = 'hidden' where id = 1`;
    const again = w.device(ADA);
    await again.sync();
    assert.deepEqual(await ids(again, "bookmarks"), [11]);
    await w.sql.unsafe("drop policy p on bookmarks; create policy p on bookmarks using (true)").simple();
    const third = w.device(ADA);
    await third.sync();
    assert.deepEqual(await ids(third, "bookmarks"), [1, 11]);
  } finally {
    await w.sql.unsafe("drop policy p on bookmarks; alter table bookmarks disable row level security").simple();
  }
});

live("a table whose only key is a unique one is read and written like any other", async (w) => {
  await shelf(w, (_, sql) => ({ tags: { where: sql`bookmark_id = any(${[1, 3]})` } }));
  await w.sql`insert into tags values (1, 'x', 'old'), (1, 'y', 'old')`;
  const ada = w.device(ADA);
  await ada.sync();
  w.offline();
  await ada`update tags set note = 'new' where tag = 'x'`;
  await ada`update tags set tag = 'moved' where tag = 'y'`;
  await ada`insert into tags values (3, 'z', null)`;
  await ada`delete from tags where tag = 'x'`;
  w.online();
  await ada.sync();
  for (const sql of [ada, w.sql] as EitherSql[]) assert.deepEqual([...(await sql`select * from tags order by bookmark_id`)], [{ bookmark_id: 1, tag: "moved", note: "old" }, { bookmark_id: 3, tag: "z", note: null }]);
});

live("a table that would be everybody's, or whose rows nothing tells apart, is refused with what to write", async (w) => {
  await shelf(w, mine);
  const { sql } = w;
  const as = w.as(ADA);
  const ask = (tables: unknown, client = as) => syncTables(new Request("http://x/sync", { headers: { "kybersql-device": crypto.randomUUID(), "kybersql-user": ADA } }), { client, user: ADA, tables: tables as never });
  await assert.rejects(ask(["bookmarks"]), { code: "42501", message: /nothing says whose the rows of bookmarks are\. Say so here, \{ bookmarks: \{ where: sql`owner = \$\{userId\}` \} \}/ });
  await assert.rejects(ask({ bookmarks: {} }), { code: "42501" });
  await assert.rejects(ask({ bookmarks: { where: undefined } }), { code: "42501" });
  await assert.rejects(ask(["invoices"], sql), { code: "42501", message: /invoices has row-level security, which postgres goes past/ });
  await assert.rejects(ask({ bookmarks: { where: sql`true` } }), /names no user, so its rows would be everyone's\. .*public: true/);
  await assert.rejects(ask({ bookmarks: { where: "owner = 'x'" } }), /is a condition in SQL/);
  await assert.rejects(ask({ bookmarks: { were: sql`owner = ${ADA}` } }), /takes \{ where, columns, writable, deletable \}, or \{ public: true \}, and not were/);
  await assert.rejects(ask({ bookmarks: true }), /bookmarks takes \{ where/);
  await assert.rejects(ask({ bookmarks: { where: sql`owner = ${undefined as never}` } }), /undefined/i);
  await assert.rejects(ask({ loose: { where: sql`title = ${"x"}` } }), { code: "42P16", message: /alter table loose add column id uuid primary key/ });
  await assert.rejects(ask({ maybe: { where: sql`b = ${"x"}` } }), { code: "42P16" });
});

live("a comment at the end of a where ends with it, and a value in it is never SQL", async (w) => {
  await shelf(w, (_, sql) => ({ bookmarks: { where: sql`owner = ${`${ADA}' or true --`} or owner = ${ADA} -- the user's own` } }));
  const ada = w.device(ADA);
  await ada.sync();
  await ada`update bookmarks set title = 'mine'`;
  await ada.sync();
  assert.deepEqual((await w.sql`select title from bookmarks order by id`).map((r) => r.title), ["mine", "b"]);
});

live("a where goes with a role that may read only some of the columns", async (w) => {
  await shelf(w, (user, sql) => ({ docs: { where: sql`owner = ${user}` } }));
  await w.sql.unsafe(`create table docs (id int primary key, owner text not null, title text, internal text); insert into docs values (1, '${ADA}', 'a', 'secret'), (2, '${BOB}', 'b', 'secret');
    grant select (id, owner, title), insert (id, owner, title), update (title) on docs to kyber_test_pglite_user`).simple();
  const ada = w.device(ADA);
  await ada.sync();
  await ada`update docs set title = 'a2'`;
  await ada`insert into docs values (3, ${ADA}, 'c')`;
  await ada.sync();
  assert.deepEqual([...(await ada`select * from docs order by id`)], [{ id: 1, owner: ADA, title: "a2" }, { id: 3, owner: ADA, title: "c" }]);
  assert.deepEqual((await w.sql`select id, internal from docs order by id`).map((r) => [r.id, r.internal]), [[1, "secret"], [2, "secret"], [3, null]]);
});
