// What a device and the server send each other through `syncTables()`: transactions, keys, values, schemas and vectors.
import assert from "node:assert/strict";
import { vector } from "@electric-sql/pglite-pgvector";
import type { RefusedWrite } from "../src/pglite/index.ts";
import { list, titles, until, url, World, worldOf } from "./pglite-server.ts";

const { live } = await worldOf("kyber_test_pglite_rows");

live("pgvector finds the nearest rows with no network, a row written there among them", async (w) => {
  const v = await World.make(url!, "kyber_test_pglite_vector", { more: `
    create extension vector;
    create table notes (id uuid primary key default gen_random_uuid(), owner text not null default me(), title text not null, embedding vector(3));
    create index on notes using hnsw (embedding vector_cosine_ops);
    alter table notes enable row level security; create policy mine on notes to kyber_test_pglite_user using (owner = me());
    grant select, insert, update, delete on notes to kyber_test_pglite_user;
    insert into notes (owner, title, embedding) values ('ada', 'cat', '[1,0,0]'), ('ada', 'dog', '[0.9,0.1,0]'), ('ada', 'car', '[0,0,1]'), ('bob', 'secret cat', '[1,0,0]')` });
  try {
    v.tables = ["notes"];
    const without = v.device("ada");
    await assert.rejects(async () => await without`select 1`, /extensions: \{ vector \}/);
    const ada = v.device("ada", { extensions: { vector } });
    await ada.sync();
    v.offline();
    const kitten = JSON.stringify([0.95, 0.05, 0.1]);
    await ada`insert into notes ${ada({ title: "kitten", embedding: kitten })}`;
    const nearest = (sql: any) => sql`select title from notes order by embedding <=> ${kitten} limit 3`;
    assert.deepEqual((await nearest(ada)).map((n: any) => n.title), ["kitten", "cat", "dog"]);
    v.net.state = "up";
    await ada.sync();
    assert.deepEqual((await nearest(v.as("ada"))).map((n: any) => n.title), ["kitten", "cat", "dog"]);
    assert.deepEqual([...(await v.sql`select embedding from notes where title = 'kitten'`)], [{ embedding: "[0.95,0.05,0.1]" }]);
  } finally {
    await v.end();
  }
});

live("a commit that touches two tables is never seen in part", async (w) => {
  const [ada, bob] = [w.device("ada"), w.device("bob")];
  await bob.sync();
  const seen: string[] = [];
  await using counts = await bob<{ l: number; t: number }[]>`select (select count(*)::int from lists) as l, (select count(*)::int from todos) as t`.watch({ onValue: ([c]) => seen.push(`${c!.l}/${c!.t}`) });
  for (let i = 0; i < 20; i++)
    await ada.begin(async (tx) => {
      const [l] = await tx<{ id: string }[]>`insert into lists ${tx({ title: `${i}`, shared: true })} returning id`;
      await tx`insert into todos ${tx({ list_id: l!.id, title: `${i}` })}`;
    });
  await ada.sync();
  await bob.sync();
  await counts.sync();
  assert.equal(seen.at(-1), "20/20");
  assert.deepEqual(seen.filter((s) => s.split("/")[0] !== s.split("/")[1]), []);
});

live("a transaction is taken or refused whole, and one rolled back here is never sent", async (w) => {
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => refused.push(r) });
  await assert.rejects(ada.begin(async (tx) => (await tx`insert into lists ${tx({ title: "no" })}`, Promise.reject(new Error("changed my mind")))), /changed my mind/);
  await ada.begin(async (tx) => {
    await tx`insert into lists ${tx({ title: "kept" })}`;
    await assert.rejects(tx.savepoint(async (sp) => sp`insert into lists ${sp({ title: "dropped", id: "not a uuid" })}`), { code: "22P02" });
  });
  // Postgres would commit nothing, so begin() does not resolve as if it had.
  await assert.rejects(ada.begin(async (tx) => void (await tx`select 1/0`.catch(() => {}))), { code: "22012" });
  await ada.begin(async (tx) => {
    await tx`insert into lists ${tx({ title: "with the next" })}`;
    await tx`insert into lists ${tx({ title: "bob's", owner: "bob" })}`;
  });
  await ada.sync();
  assert.deepEqual((await w.sql`select title from lists`).map((l) => l.title), ["kept"]);
  assert.deepEqual((await ada`select title from lists`).map((l) => l.title), ["kept"]);
  assert.deepEqual(refused.map((r) => r.writes.length), [2]);
});

live("a delete that cascades here cascades there, and an upsert, a changed key and a swap arrive as they are", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada);
  await ada`insert into todos ${ada([{ list_id: id, title: "a", slug: "1" }, { list_id: id, title: "b", slug: "2" }])}`;
  await ada.sync();
  const moved = crypto.randomUUID();
  await ada`update todos set id = ${moved} where title = 'a'`;
  await ada`insert into todos ${ada({ id: moved, list_id: id, title: "z" })} on conflict (id) do update set title = excluded.title`;
  await ada.sync();
  assert.deepEqual([...(await w.sql`select id, title from todos where slug = '1'`)], [{ id: moved, title: "z" }]);
  // The server swaps two unique values in one commit, which row by row would clash.
  await w.sql.begin(async (tx) => {
    await tx`update todos set slug = 'x' where slug = '1'`;
    await tx`update todos set slug = '1' where slug = '2'`;
    await tx`update todos set slug = '2' where slug = 'x'`;
  });
  await ada.sync();
  assert.deepEqual((await ada`select title from todos order by slug`).map((t) => t.title), ["b", "z"]);
  await ada`delete from lists`;
  assert.deepEqual(await titles(ada), []);
  await ada.sync();
  assert.equal((await w.sql`select from todos`).length, 0);
  await assert.rejects(async () => await ada`truncate todos cascade`, { code: "0A000" });
});

live("a changed key is an update there too: rows the device does not hold still refer to it, and a refusal puts it back", async (w) => {
  w.tables = ["lists"];
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => void refused.push(r) });
  const [id, moved, free] = [await list(ada), crypto.randomUUID(), crypto.randomUUID()];
  await ada.sync();
  await w.as("ada")`insert into todos ${w.sql({ list_id: id, title: "unseen" })}`;
  w.offline();
  await ada`update lists set id = ${moved}`;
  await ada`insert into lists ${ada({ id: free, title: "free" })}`;
  await ada`update lists set id = ${id}, title = 'back' where id = ${free}`;
  assert.deepEqual((await ada`select id, title from lists order by title`).map((l) => [l.id, l.title]), [[id, "back"], [moved, "home"]]);
  // What the server sends meanwhile goes beneath them.
  w.online();
  await ada.sync();
  assert.deepEqual(refused.map((r) => [r.code, r.writes.map((x) => x.kind)]), [["23503", ["update"]], ["23505", ["update"]]]);
  const rows = [[id, "home"], [free, "free"]].sort();
  assert.deepEqual((await ada`select id, title from lists`).map((l) => [l.id, l.title]).sort(), rows);
  assert.deepEqual((await w.sql`select id, title from lists`).map((l) => [l.id, l.title]).sort(), rows);
  assert.equal((await w.sql`select from todos`).length, 1);
});

live("a live query reads a column by the type it has now, and says so", async (w) => {
  const ada = w.device("ada");
  await ada`insert into lists ${ada({ title: "1" })}`;
  await ada.sync();
  let told: unknown;
  await using live = await ada`select title from lists`.watch({ onValue: (rows) => (told = rows[0]!.title) });
  try {
    w.offline();
    await w.sql`alter table lists alter column title type int using title::int`;
    w.online();
    await live.sync();
    assert.deepEqual([live.data[0]!.title, told], [1, 1]);
  } finally {
    await w.sql`alter table lists alter column title type text using title::text`;
  }
});

live("rows with ids from a sequence are inserted with no network, by two devices, and never clash", async (w) => {
  const [one, two] = [w.device("ada"), w.device("ada")];
  await Promise.all([one.sync(), two.sync()]);
  await until("both were handed ids", async () => (await one`select from kybersql.ids`).length === 200 && (await two`select from kybersql.ids`).length === 200);
  w.offline();
  const ids: number[] = [];
  for (const sql of [one, two]) for (let i = 0; i < 30; i++) ids.push((await sql<{ id: number }[]>`insert into counters ${sql({ n: i })} returning id`)[0]!.id);
  w.online();
  await Promise.all([one.sync(), two.sync()]);
  await w.sql`insert into counters (owner) values ('ada')`;
  assert.equal(new Set(ids).size, 60);
  assert.deepEqual((await w.sql`select id from counters where n > 0 or id = any(${ids})`).length, 60);
  await one.sync();
  assert.equal((await one`select from counters`).length, 61);
});

live("a schema that changed while a device was away is taken up, and its unsent writes go on it", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada);
  await ada.sync();
  w.offline();
  await ada`insert into todos ${ada({ list_id: id, title: "before" })}`;
  try {
    await w.sql.unsafe("alter table todos add column stars int not null default 3; alter type priority add value 'urgent'; alter table lists alter column title type varchar(50)").simple();
    w.online();
    await ada.sync();
    assert.deepEqual([...(await ada`select title, stars from todos`)], [{ title: "before", stars: 3 }]);
    await ada`update todos set priority = 'urgent', stars = 5`;
    await ada.sync();
    assert.deepEqual([...(await w.sql`select priority, stars from todos`)], [{ priority: "urgent", stars: 5 }]);
  } finally {
    await w.sql`alter table todos drop column stars`;
  }
});

live("every value arrives as it was, both ways", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada);
  const values = { tags: ["a b", 'q"\\', "", "NULL", "é😀"], due: "2026-02-03 04:05:06.123456+00", amount: "12345678.90", big: 9007199254740993n, meta: ada.json({ a: [1, null, "x\n"], b: { c: 1.5 } }), title: "tab\t and\nline" };
  await ada`insert into todos ${ada({ list_id: id, ...values })}`;
  await ada.sync();
  const text = "select tags::text, due::timestamptz(6) at time zone 'utc' as due, extract(epoch from due)::text as e, amount::text, big::text, meta::text, title, extract(epoch from created_at)::text as c from todos";
  const here = [...(await ada.unsafe(text))];
  assert.deepEqual(here, [...(await w.sql.unsafe(text))]);
  assert.equal((here[0] as any).big, "9007199254740993");
  await w.sql`update todos set tags = array_append(tags, null), meta = '"text"', big = -big, due = 'infinity'`;
  await ada.sync();
  assert.deepEqual([...(await ada`select tags, meta, big, due from todos`)], [{ tags: [...values.tags, null], meta: "text", big: "-9007199254740993", due: Infinity }]);
});

live("a live query on the device follows its own writes, others', and what a refusal undoes", async (w) => {
  const [ada, bob] = [w.device("ada", { onRefused() {} }), w.device("bob")];
  const id = await list(ada);
  await ada.sync();
  const events: string[] = [];
  const todos = await ada<{ id: string; title: string; done: boolean }[]>`select id, title, done from todos order by title`.watch({
    key: (t) => t.id,
    onAdded: (e) => events.push(`+${e.row.title}@${e.newIndex}`),
    onChanged: (e) => events.push(`${e.previous.title}>${e.row.title}@${e.newIndex}`),
    onRemoved: (e) => events.push(`-${e.row.title}`),
  });
  await ada`insert into todos ${ada({ list_id: id, title: "b" })}`;
  await todos.sync();
  const [kept] = todos.data;
  await ada.sync();
  await bob.sync();
  await bob`insert into todos ${bob({ list_id: id, title: "a" })}`;
  await bob.sync();
  await ada.sync();
  await todos.sync();
  assert.equal(todos.data[1], kept, "a row that did not change is the object it was");
  await ada`update todos set title = 'c' where title = 'a'`;
  await todos.sync();
  await ada`delete from todos where title = 'b'`;
  await todos.sync();
  assert.deepEqual(events, ["+b@0", "+a@0", "a>c@1", "-b"]);
  const loop = todos[Symbol.asyncIterator]();
  const next = loop.next();
  await ada`update todos set done = true`;
  assert.equal((await next).value.kind, "changed");
  await todos.close();
  assert.deepEqual([(await loop.next()).done, todos.status], [true, "closed"]);
  await assert.rejects(ada.begin(async (tx) => (tx as any)`select 1`.watch()), /does not start in a transaction/);
});

live("part of a table, by a query, and as many parameters as it needs", async (w) => {
  const user = w.as("ada");
  w.tables = { lists: user`select id, title, owner from lists where title <> ${"$1 skipped"}`, todos: user`select id, list_id, title, done from todos where not done and title not like ${"%'$1'%"}` };
  const ada = w.device("ada");
  await ada.sync();
  const id = await (async () => (await ada<{ id: string }[]>`insert into lists ${ada({ title: "l" })} returning id`)[0]!.id)();
  await ada`insert into todos ${ada([{ list_id: id, title: "a" }, { list_id: id, title: "b" }])}`;
  await ada`update todos set done = true where title = 'a'`;
  await ada.sync();
  assert.deepEqual(await titles(ada), ["b"]);
  assert.deepEqual((await w.sql`select title, done, priority from todos order by title`).map((t) => [t.title, t.done, t.priority]), [["a", true, "low"], ["b", false, "low"]]);
});
