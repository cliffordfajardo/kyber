// What a route gives a browser unless it says more: tables to read, and nothing to write.
//
// The story: Ada (user_8c1f2e9a) and Bob (user_b72d04c1) each have orders in one table, which also holds what neither is to
// know or to set. Every rule is tried twice. Once as an app's own query, which fails on the device as it is made and says
// what the route would have to say. And once as a forged request, made with fetch, which no device of ours sends.
import assert from "node:assert/strict";
import type { RefusedWrite } from "../src/pglite/index.ts";
import { inspectSync, sharedRows, syncTables } from "../src/pglite/server.ts";
import { STREAM } from "../src/pglite/wire.ts";
import { type EitherSql, until, type World, worldOf } from "./pglite-server.ts";

const { live } = await worldOf("kyber_test_pglite_access");
const ADA = "user_8c1f2e9a";
const BOB = "user_b72d04c1";

const DDL = `
  create function fee(n int) returns int immutable language sql as $$ select n * 7731 $$;
  create function signing_key() returns text stable security definer language sql as $$ select 'sk_live_1' $$;
  create table orders (
    id int generated always as identity primary key, owner text not null default me(), title text not null default 'untitled', is_admin bool not null default false,
    risk int not null default 3, signed text default signing_key(), label text generated always as (upper(title)) stored, risk_twice int generated always as (risk * 2) stored,
    fee int generated always as (fee(3)) stored, created_at timestamptz not null default now(), constraint sane check (risk < 1234567), constraint named check (title <> 'constraint-word'));
  create index orders_risky on orders (title) where risk > 7654321;
  create index orders_title on orders (title);
  create table prices (id int primary key, cents int not null);
  create table replies (id uuid primary key default gen_random_uuid(), order_id int not null references orders on delete cascade, body text);
  insert into prices values (1, 100);
  alter table orders enable row level security; create policy p on orders using (owner = me());
  alter table replies enable row level security; create policy p on replies using (exists (select from orders o where o.id = order_id));
  grant all on orders, prices, replies to kyber_test_pglite_user; grant usage on all sequences in schema public to kyber_test_pglite_user;`;
const made = new WeakSet<World>();
/** Ada's order and Bob's, and a route that gives the tables exactly as they are here. */
async function shop(w: World, tables: unknown): Promise<World> {
  if (!made.has(w)) await w.sql.unsafe(DDL).simple();
  made.add(w);
  await w.sql.unsafe(`truncate orders, replies restart identity; insert into orders (owner, title) values ('${ADA}', 'ada one'), ('${BOB}', 'bob one')`).simple();
  w.exact = true;
  w.tables = tables;
  return w;
}
/** Sends changes as Ada, without a device, and says why the server refused them, if it did. */
function forger(w: World) {
  const device = crypto.randomUUID();
  let seq = 0;
  return async (...changes: unknown[]) => {
    const response = await fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": device }, body: JSON.stringify({ writes: [{ seq: ++seq, changes }] }) });
    return ((await response.json()) as any).answers[0]?.refused?.code;
  };
}
const table = "public.orders";
const orders = async (sql: EitherSql, columns = "id, owner, title") => (await sql.unsafe(`select ${columns} from orders order by id`)).map((r) => Object.values(r));

live("a table named is a table to read: no row of it is added, changed or deleted, not even one's own", async (w) => {
  await shop(w, ["orders"]);
  const ada = w.device(ADA);
  await ada.sync();
  assert.deepEqual(await orders(ada), [[1, ADA, "ada one"]]);
  const denied = { code: "42501", message: /orders is not a table to write in the local database: syncTables\(\) says what a user may write, \{ orders: \{ writable: / };
  await assert.rejects(async () => await ada`insert into orders (title) values ('x')`, denied);
  await assert.rejects(async () => await ada`update orders set title = 'x'`, denied);
  await assert.rejects(async () => await ada`delete from orders`, { code: "42501", message: /\{ orders: \{ deletable: true \} \}/ });
  const post = forger(w);
  assert.equal(await post({ table, kind: "insert", key: { id: "1" }, new: { title: "x" } }), "42501");
  assert.equal(await post({ table, kind: "update", key: { id: "1" }, new: { title: "x" } }), "42501");
  assert.equal(await post({ table, kind: "update", key: { id: "1" }, new: {} }), "42501");
  assert.equal(await post({ table, kind: "delete", key: { id: "1" } }), "42501");
  assert.deepEqual(await orders(w.sql), [[1, ADA, "ada one"], [2, BOB, "bob one"]]);
});

live("a user writes the columns named and no other, and what the rest of a new row holds is the server's to say", async (w) => {
  await shop(w, { orders: { writable: ["title"] } });
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await assert.rejects(async () => await ada`update orders set is_admin = true`, { code: "42501", message: /orders\.is_admin is not a column to write in the local database: .*writable: \["title", "is_admin"\]/ });
  await assert.rejects(async () => await ada`insert into orders (title, is_admin) values ('x', true)`, { code: "42501" });
  await assert.rejects(async () => await ada`insert into orders (title, owner) values ('x', ${BOB})`, { code: "42501" });
  await assert.rejects(async () => await ada`insert into orders (title, created_at) values ('x', '2001-01-01')`, { code: "42501" });
  await assert.rejects(async () => await ada`update orders set id = 77`, { code: "42501" });
  await assert.rejects(async () => await ada`delete from orders`, { code: "42501", message: /deletable/ });
  // What the default would have been is nothing of the user's.
  await ada`insert into orders ${ada({ title: "ada two", is_admin: false, owner: ADA })}`;
  await ada`update orders set title = 'ada 1', is_admin = is_admin where id = 1`;
  w.online();
  await ada.sync();
  assert.deepEqual(refused, []);
  assert.deepEqual((await orders(w.sql, "owner, title, is_admin, risk")).sort(), [[ADA, "ada 1", false, 3], [ADA, "ada two", false, 3], [BOB, "bob one", false, 3]]);

  const post = forger(w);
  assert.equal(await post({ table, kind: "update", key: { id: "1" }, new: { title: "x", is_admin: "true" } }), "42501");
  assert.equal(await post({ table, kind: "update", key: { id: "1" }, new: { created_at: "2001-01-01" } }), "42501");
  assert.equal(await post({ table, kind: "update", key: { id: "1" }, new: { id: "900" } }), "42501");
  assert.equal(await post({ table, kind: "delete", key: { id: "1" } }), "42501");
  assert.equal(await post({ table, kind: "insert", key: {}, new: { title: "forged", is_admin: "true" } }), "42501");
  assert.equal(await post({ table, kind: "insert", key: {}, new: { title: "forged", owner: BOB } }), "42501");
  assert.equal((await w.sql`select from orders where title = 'forged'`).length, 0);
});

live("a time listed is when it was written offline, and one that is not is when the server heard", async (w) => {
  await shop(w, { orders: { writable: ["title", "created_at"] } });
  const ada = w.device(ADA);
  await ada.sync();
  w.offline();
  const [{ at } = { at: "" }] = await ada<{ at: string }[]>`insert into orders (title) values ('offline') returning created_at::text as at`;
  w.online();
  await ada.sync();
  assert.equal((await w.sql`select created_at = ${at}::text::timestamptz as same from orders where title = 'offline'`)[0]!.same, true);
});

live("an id is the server's to hand out: one made up is refused, and none is given for a table nobody adds to", async (w) => {
  await shop(w, { orders: { writable: ["title"] } });
  const post = forger(w);
  for (const id of ["500000", "-1", "1e3", "x"]) assert.equal(await post({ table, kind: "insert", key: { id }, new: { id, title: "x" } }), "42501");
  // Another user's device was handed some for the rows it adds offline, and its own are of no use to anyone else.
  const bob = w.device(BOB);
  await bob.sync();
  w.offline(BOB);
  const [{ id } = { id: 0 }] = await bob<{ id: number }[]>`insert into orders (title) values ('from bob') returning id`;
  assert.equal(await post({ table, kind: "insert", key: { id: String(id) }, new: { id: String(id), title: "x" } }), "42501");
  w.online(BOB);
  await bob.sync();
  assert.equal((await w.sql`select owner from orders where id = ${id}`)[0]!.owner, BOB);

  const device = crypto.randomUUID();
  const send = async (body: object) => (await (await fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": device }, body: JSON.stringify({ writes: [], ...body }) })).json()) as any;
  const [mine, next] = (await send({ ids: { [table]: { id: 2 } } })).ids[table].id as string[];
  const insert = (id: string) => ({ table, kind: "insert", key: { id }, new: { id, title: "handed out" } });
  assert.deepEqual((await send({ writes: [{ seq: 1, changes: [insert(mine!), insert(next!)] }] })).answers, []);
  // Used up, whatever has become of the row.
  await w.sql`delete from orders where id = ${mine!}`;
  assert.equal((await send({ writes: [{ seq: 2, changes: [insert(mine!)] }] })).answers[0].refused.code, "42501");
  for (let i = 0; i < 12; i++) await send({ ids: { [table]: { id: 1000 } } });
  assert.equal((await send({ ids: { [table]: { id: 1000 } } })).ids[table], undefined);
  w.tables = ["orders"];
  assert.deepEqual((await send({ ids: { [table]: { id: 2 } } })).ids, {});
});

live("a public table is everyone's to read and nobody's to write, and takes no other word", async (w) => {
  await shop(w, { prices: { public: true } });
  const [ada, bob] = [w.device(ADA), w.device(BOB)];
  await Promise.all([ada.sync(), bob.sync()]);
  for (const sql of [ada, bob]) assert.deepEqual([...(await sql`select * from prices`)], [{ id: 1, cents: 100 }]);
  await assert.rejects(async () => await ada`update prices set cents = 0`, { code: "42501" });
  assert.equal(await forger(w)({ table: "public.prices", kind: "update", key: { id: "1" }, new: { cents: "0" } }), "42501");
  const ask = (of: unknown, client = w.as(ADA)) => inspectSync({ client, tables: { prices: of } as never });
  await assert.rejects(ask({ public: true, writable: ["cents"] }), /takes no where, writable or deletable/);
  await assert.rejects(ask({ public: false }), /public is true, or left out/);
  await assert.rejects(ask({}), { code: "42501", message: /\{ prices: \{ public: true \} \}/ });
  // Nor does it open a table whose policies the client goes past.
  await assert.rejects(inspectSync({ client: w.sql, tables: { orders: { public: true } } }), { code: "42501", message: /goes past/ });
});

live("a column that is not to be written, or is not there, is a mistake in the route and said to be", async (w) => {
  await shop(w, []);
  const ask = (of: unknown) => inspectSync({ client: w.as(ADA), tables: { orders: of } as never });
  await assert.rejects(ask({ writable: ["titel"] }), { code: "42703", message: /orders has no column titel/ });
  await assert.rejects(ask({ writable: ["label"] }), { code: "428C9" });
  await assert.rejects(ask({ columns: ["id", "title"], writable: ["risk"] }), { code: "42703", message: /not among the columns/ });
  await assert.rejects(ask({ columns: ["id", "nope"] }), { code: "42703" });
  await assert.rejects(ask({ writable: true }), /writable is a list of its columns/);
  await assert.rejects(ask({ deletable: "yes" }), /deletable is true or false/);
});

live("what a browser is not sent, nothing it is sent speaks of", async (w) => {
  await shop(w, { orders: { columns: ["id", "owner", "title", "is_admin", "signed", "label", "risk_twice", "fee", "created_at"], writable: ["title"] } });
  const { sql } = await inspectSync({ client: w.as(ADA), tables: w.tables });
  const all = sql.join("\n");
  // The hidden column by an index, a check and a generated column, the app's function, and what a security definer's says.
  for (const word of ["7654321", "1234567", "risk *", "orders_risky", "sane", "7731", "fee(", "sk_live_1", "signing_key"]) assert.ok(!all.includes(word), `${word} is not sent`);
  for (const word of ["orders_title", "constraint-word", "upper(title)"]) assert.ok(all.includes(word), `${word} is sent`);
  const ada = w.device(ADA);
  await ada.sync();
  assert.deepEqual(await orders(ada, "risk_twice, fee, label"), [[6, 23193, "ADA ONE"]]);
  // A table to read is sent no rules for writing it.
  const read = (await inspectSync({ client: w.as(ADA), tables: ["orders"] })).sql.join("\n");
  for (const word of ["constraint-word", "untitled", "now()", "me()", ADA]) assert.ok(!read.includes(word), `${word} is not sent`);
});

live("a conflict tells nothing of a column that is no longer sent", async (w) => {
  await shop(w, { orders: { writable: ["title", "risk"] } });
  const device = crypto.randomUUID();
  const body = JSON.stringify({ writes: [{ seq: 1, changes: [{ table, kind: "update", key: { id: "1" }, new: { risk: "9" }, old: { risk: "8" } }] }] });
  const post = async () => ((await (await fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": device }, body })).json()) as any).answers[0].conflicts;
  assert.deepEqual(await post(), [{ table, key: { id: "1" }, columns: { risk: "3" } }]);
  w.tables = { orders: { columns: ["id", "title"], writable: ["title"] } };
  assert.deepEqual(await post(), []);
});

live("a cascade and a trigger reach rows a user may not write, on both sides", async (w) => {
  await shop(w, { orders: { deletable: true }, replies: { writable: ["order_id", "body"] } });
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  await ada`insert into replies (order_id, body) values (1, 'hello')`;
  await assert.rejects(async () => await ada`delete from replies`, { code: "42501" });
  await ada`delete from orders`;
  assert.equal((await ada`select from replies`).length, 0);
  await ada.sync();
  assert.deepEqual([refused, (await w.sql`select from replies`).length, await orders(w.sql)], [[], 0, [[2, BOB, "bob one"]]]);
});

live("a user has so many devices, and a request so many writes, each what it should be", async (w) => {
  await shop(w, ["orders"]);
  const post = (body: unknown) => fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": crypto.randomUUID() }, body: JSON.stringify(body) });
  await post({ writes: [] });
  await w.sql`insert into kybersql.devices (id, owner, seq, seen) select gen_random_uuid(), ${ADA}, 1, now() - interval '1 day' from generate_series(1, 1200)`;
  assert.deepEqual(new Set(await Promise.all(Array.from({ length: 40 }, async () => (await post({ writes: [{ seq: 1, changes: [] }] })).status))), new Set([200]));
  assert.ok((await w.sql`select from kybersql.devices where owner = ${ADA}`).length <= 1000 + 40);
  assert.equal((await post({ writes: Array.from({ length: 101 }, (_, i) => ({ seq: i + 1, changes: [] })) })).status, 413);
  for (const change of [{ table: { toString: 1 }, kind: "insert", key: {} }, { table, kind: 1, key: {} }]) assert.equal((await post({ writes: [{ seq: 1, changes: [change] }] })).status, 400);
  for (const n of [{ valueOf: 1 }, "5", -1, 1.5]) assert.equal((await post({ writes: [], ids: { [table]: { id: n } } })).status, 400);
});

live("a stream ends now and then, so that the route hears again who is asking, and the app sees nothing of it", async (w) => {
  const { ms } = STREAM;
  STREAM.ms = 400;
  try {
    await shop(w, { orders: { writable: ["title"] } });
    let asked = 0;
    w.route = () => (asked++, w.tables);
    const said: string[] = [];
    const ada = w.device(ADA, { onStatus: (s) => void said.push(s.status) });
    await ada.sync();
    said.length = 0;
    await until("it asked again, twice", () => asked > 3);
    await w.sql`update orders set title = 'later' where id = 1`;
    await until("it still hears", async () => (await orders(ada))[0]![2] === "later");
    assert.deepEqual(said.filter((s) => s !== "live"), []);
  } finally {
    STREAM.ms = ms;
  }
});

live("an app's own tests can hold what a browser is sent, and that no two users are sent one row", async (w) => {
  await shop(w, {});
  const tables = { orders: { columns: ["id", "title"], writable: ["title"] }, prices: { public: true } } as const;
  assert.deepEqual(await inspectSync({ client: w.as(ADA), tables }), {
    tables: { "public.orders": { reads: ["id", "title"], writes: ["title"], deletes: false, public: false }, "public.prices": { reads: ["id", "cents"], writes: [], deletes: false, public: true } },
    sql: [
      `create table "public"."orders" ("id" integer default kybersql.next_id('public.orders', 'id')::integer not null, "title" text default 'untitled'::text not null, primary key ("id"))`,
      `create table "public"."prices" ("id" integer not null, "cents" integer not null, primary key ("id"))`,
      "alter table public.orders add constraint named CHECK ((title <> 'constraint-word'::text))",
      "CREATE INDEX orders_title ON public.orders USING btree (title)",
    ],
  });
  const [ada, bob] = [ADA, BOB].map((u) => ({ client: w.as(u), tables }));
  assert.deepEqual(await sharedRows(ada!, bob!), []);
  await w.sql.unsafe("create policy leak on orders for select using (true)").simple();
  try {
    assert.deepEqual(await sharedRows(ada!, bob!), [{ table, key: "{1}" }, { table, key: "{2}" }]);
  } finally {
    await w.sql.unsafe("drop policy leak on orders").simple();
  }
  // Not through a route, which is another's request to make.
  await assert.rejects(syncTables(new Request("http://x/sync", { headers: { "kybersql-device": crypto.randomUUID(), "kybersql-user": ADA } }), { client: w.sql, user: ADA, tables: ["orders"] }), { code: "42501" });
});

live("what a user wrote offline is refused, and never dropped, where the route has since stopped taking it", async (w) => {
  await shop(w, { orders: { writable: ["title", "risk"] } });
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`insert into orders (title, risk) values ('typed', 8)`;
  w.tables = { orders: { writable: ["title"] } };
  w.online();
  await ada.sync();
  assert.deepEqual(refused.map((r) => [r.code, r.writes[0]!.values!.risk]), [["42501", 8]]);
  // And what was the server's to say is still not the user's once the route takes it, nor in the way once it is not sent.
  w.offline();
  await ada`insert into orders (title) values ('plain')`;
  w.tables = { orders: { columns: ["id", "title", "owner"], writable: ["title", "owner"] } };
  w.online();
  await ada.sync();
  assert.equal(refused.length, 1);
  assert.deepEqual((await orders(w.sql, "owner, title, risk")).at(-1), [ADA, "plain", 3]);
});

live("a row written out of the ones sent can still be deleted, or taken back, before anything was sent", async (w) => {
  await shop(w, { orders: { where: w.sql`not is_admin`, writable: ["title", "is_admin"], deletable: true } });
  await w.sql`insert into orders (owner, title) values (${ADA}, 'ada two')`;
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`update orders set is_admin = true where title = 'ada one'`;
  await ada`delete from orders where title = 'ada one'`;
  await ada`update orders set is_admin = true where title = 'ada two'`;
  await ada`update orders set is_admin = false where title = 'ada two'`;
  w.online();
  await ada.sync();
  assert.deepEqual(refused, []);
  for (const sql of [ada, w.sql.as({ role: "kyber_test_pglite_user", settings: { "app.user_id": ADA } })] as EitherSql[]) assert.deepEqual(await orders(sql, "title, is_admin"), [["ada two", false]]);
});

live("a row made and deleted offline is no conflict with itself, where conflicts are refused", async (w) => {
  await shop(w, { orders: { writable: ["title"], deletable: true } });
  w.options = { conflict: "refuse" };
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`insert into orders (title) values ('brief')`;
  await ada`delete from orders where title = 'brief'`;
  w.online();
  await ada.sync();
  assert.deepEqual([refused, (await orders(w.sql)).length], [[], 2]);
  // A row someone else changed is one still, in a column nobody writes here too.
  w.offline();
  await w.sql`update orders set risk = 4 where id = 1`;
  await ada`delete from orders where id = 1`;
  w.online();
  await ada.sync();
  assert.deepEqual(refused.map((r) => r.code), ["40001"]);
});

live("defaults of an app's own functions hold on a device, whatever they read and whoever else uses them", async (w) => {
  await shop(w, {});
  await w.sql.unsafe(`
    create table conf (id int primary key, step int not null); insert into conf values (1, 5);
    create function step() returns int stable language sql as $$ select step from conf where id = 1 $$;
    create function "makeKey"() returns text volatile language sql as $$ select md5(random()::text) $$;
    create function how_many() returns bigint stable language plpgsql as $$ begin return (select count(*) from steps); end $$;
    create table keyed (id text primary key default "makeKey"(), code text default "makeKey"(), title text);
    create table steps (id uuid primary key default gen_random_uuid(), n int default step(), owner text not null default me(), before bigint, title text);
    alter table steps alter column before set default how_many();
    alter table conf enable row level security; alter table keyed enable row level security; alter table steps enable row level security;
    create policy p on conf using (true); create policy p on keyed using (true); create policy p on steps using (owner = me()); grant all on conf, keyed, steps to kyber_test_pglite_user`).simple();
  w.tables = { conf: {}, keyed: { writable: ["title"] }, steps: { writable: ["title"] } };
  w.options = { functions: ["step", "makeKey", "how_many", "me"] };
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`insert into keyed (title) values ('a')`;
  await ada`insert into steps (title) values ('a'), ('b')`;
  assert.deepEqual((await ada`select n, owner from steps`).map((r) => ({ ...r })), [{ n: 5, owner: ADA }, { n: 5, owner: ADA }]);
  const [{ id } = { id: "" }] = await ada<{ id: string }[]>`select id from keyed`;
  w.online();
  await ada.sync();
  assert.deepEqual([refused, (await w.sql`select id from keyed`).map((r) => r.id)], [[], [id]]);
});

live("a trigger that writes a table nobody else may, one with ids of the server's, does all its work on the device", async (w) => {
  await shop(w, {});
  await w.sql.unsafe(`
    create table history (id bigint generated always as identity primary key, at timestamptz not null default now(), title text);
    create table notes (id uuid primary key default gen_random_uuid(), title text, tag text not null);
    create table kinds (id int primary key); insert into kinds values (0), (1);
    create table marks (kind int default 0 references kinds on delete set default, id int, primary key (kind, id)); insert into marks values (1, 1);
    create function noted() returns trigger language plpgsql as $$ begin insert into history (title) values (new.title); new.tag := 'noted'; return new; end $$;
    create trigger noted before insert on notes for each row execute function noted();
    ${["history", "notes", "kinds", "marks"].map((t) => `alter table ${t} enable row level security; create policy p on ${t} using (true); grant all on ${t} to kyber_test_pglite_user;`).join("\n")}
    grant usage on all sequences in schema public to kyber_test_pglite_user`).simple();
  w.tables = { history: {}, notes: { writable: ["title"] }, kinds: { deletable: true }, marks: {} };
  w.options = { functions: ["noted"] };
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`insert into notes (title) values ('a'), ('b')`;
  await ada`delete from kinds where id = 1`;
  const all = async (sql: EitherSql) => [(await sql`select title, at is not null as at from history order by title`).map((r) => [r.title, r.at]), (await sql`select title, tag from notes order by title`).map((r) => [r.title, r.tag]), (await sql`select kind from marks`).map((r) => r.kind)];
  const expected = [[["a", true], ["b", true]], [["a", "noted"], ["b", "noted"]], [0]];
  assert.deepEqual(await all(ada), expected);
  w.online();
  await ada.sync();
  assert.deepEqual([refused, await all(w.sql), await all(ada)], [[], expected, expected]);
  assert.deepEqual((await ada`select id from history order by id`).map((r) => String(r.id)), (await w.sql`select id from history order by id`).map((r) => String(r.id)));
  // The same with nothing named: the default is still the foreign key's to give.
  w.options = {};
  assert.match((await inspectSync({ client: w.as(ADA), tables: ["kinds", "marks"] })).sql.join("\n"), /"kind" integer default 0/);
});

live("a row referred to by what its default makes up is one the route must let the user name", async (w) => {
  await shop(w, {});
  await w.sql.unsafe(`create table parent (id int primary key, title text, code uuid unique not null default gen_random_uuid()); create table child (id int primary key, pid uuid references parent (code));
    alter table parent enable row level security; alter table child enable row level security; create policy p on parent using (true); create policy p on child using (true); grant all on parent, child to kyber_test_pglite_user`).simple();
  const ask = (writable: string[]) => inspectSync({ client: w.as(ADA), tables: { parent: { writable }, child: { writable: ["pid"] } } });
  await assert.rejects(ask(["title"]), { code: "42501", message: /child refers to parent by code, .* list code in parent's writable/ });
  await ask(["title", "code"]);
});

live("a key is a user's to give only where a default makes it up, and the rest of one is listed like any column", async (w) => {
  await shop(w, {});
  const of = ["memberships", "coded"];
  await w.sql.unsafe(`create table memberships (org text not null default 'org_1', person text not null default me(), role text not null default 'member', note text, primary key (org, person, role));
    create function code() returns text volatile language sql as $$ select md5(random()::text) $$;
    create table coded (id text primary key default code(), title text);
    ${of.map((t) => `alter table ${t} enable row level security; create policy p on ${t} using (true); grant all on ${t} to kyber_test_pglite_user;`).join("\n")}`).simple();
  w.tables = { memberships: { writable: ["note"] } };
  const ada = w.device(ADA);
  await ada.sync();
  await assert.rejects(async () => await ada`insert into memberships (role, note) values ('admin', 'x')`, { code: "42501", message: /memberships\.role is not a column to write/ });
  await ada`insert into memberships (note) values ('plain')`;
  await ada`update memberships set note = 'edited'`;
  await ada.sync();
  const post = forger(w);
  assert.equal(await post({ table: "public.memberships", kind: "insert", key: {}, new: { role: "admin", note: "x" } }), "42501");
  assert.deepEqual([...(await w.sql`select * from memberships`)], [{ org: "org_1", person: ADA, role: "member", note: "edited" }]);
  // One that a device could not make up is the route's mistake.
  const ask = (coded: object, functions: string[] = []) => inspectSync({ client: w.as(ADA), tables: { coded }, functions });
  await assert.rejects(ask({ writable: ["title"] }), { code: "42883", message: /name the function it calls in functions, or list id in writable/ });
  await ask({ writable: ["title"] }, ["code"]);
  await ask({ writable: ["title", "id"] });
  await ask({});
  await w.sql.unsafe("revoke insert on coded from kyber_test_pglite_user; grant insert (title) on coded to kyber_test_pglite_user").simple();
  await assert.rejects(ask({ writable: ["title"] }, ["code"]), { code: "42501", message: /grant insert \(id\) on coded to kyber_test_pglite_user/ });
});

live("nothing of a type, a name or a value reaches a browser because a function's text happens to hold its letters", async (w) => {
  await shop(w, {});
  await w.sql.unsafe(`create schema staff; create type staff.plan as enum ('free', 'unreleased_2027'); create type hue as enum ('red'); create type staff.shade as enum ('hidden_shade'); create domain staff.code as text check (value ~ '^PRIV_');
    grant usage on schema staff to kyber_test_pglite_user;
    create function helper(explanation text) returns text language plpgsql as $$ declare c hue := 'red'; begin /* a shade */ return explanation || ' postal code of a plan' || c::text; end $$;
    create function inner_secret() returns text stable security definer language sql as $$ select 'sk_live_999' $$;
    create function wrapped() returns text stable language sql as $$ select inner_secret() $$;
    create table tokens (id uuid primary key default gen_random_uuid(), token text default wrapped(), title text, kind text generated always as (case when title = 'user' then 'person' else 'thing' end) stored,
      stamp text unique default (current_user || '-' || gen_random_uuid()::text), hidden int, constraint secret_limit check (hidden < 5), constraint short_title check (length(title) < 9));
    alter table tokens enable row level security; create policy p on tokens using (true); grant all on tokens to kyber_test_pglite_user`).simple();
  w.tables = { tokens: { columns: ["id", "token", "title", "kind", "stamp"], writable: ["title"] } };
  w.options = { functions: ["helper"] };
  const all = (await inspectSync({ client: w.as(ADA), tables: w.tables, functions: ["helper"] })).sql.join("\n");
  for (const word of ["unreleased_2027", "hidden_shade", "PRIV_", "sk_live_999"]) assert.ok(!all.includes(word), `${word} is not sent`);
  assert.ok(all.includes(`"hue" as enum ('red')`) && all.includes("'person'"));
  const refused: RefusedWrite[] = [];
  const ada = w.device(ADA, { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  await ada`insert into tokens (title) values ('a')`;
  await ada`insert into tokens (title) values ('user')`;
  assert.equal((await ada`select kind from tokens where title = 'user'`)[0]!.kind, "person");
  await ada.sync();
  assert.equal(refused.length, 0);
  // What a refusal names is what the user is sent.
  await w.sql`alter table tokens alter column hidden set default 7`;
  await ada`insert into tokens (title) values ('b')`;
  await ada.sync();
  assert.deepEqual([refused.map((r) => r.code), JSON.stringify(refused).includes("secret")], [["23514"], false]);
});

live("a where calls the table by its name, and one that only says the word user names none", async (w) => {
  await shop(w, {});
  await w.sql.unsafe(`create table rooms (id int primary key, owner text); create table chats (id int primary key, room int, title text); insert into rooms values (1, '${ADA}'), (2, '${BOB}'); insert into chats values (1, 1, 'a'), (2, 2, 'b')`).simple();
  const chats = { where: w.sql`exists (select from rooms where rooms.id = chats.room and rooms.owner = ${ADA})`, writable: ["title"] };
  w.plain = true;
  w.tables = { chats };
  const ada = w.device(ADA);
  await ada.sync();
  await ada`update chats set title = 'mine'`;
  await ada.sync();
  assert.deepEqual((await w.sql`select title from chats order by id`).map((r) => r.title), ["mine", "b"]);
  for (const where of [w.sql`title <> 'user'`, w.sql`title <> 'x' -- current_user`]) await assert.rejects(inspectSync({ client: w.sql, tables: { chats: { where } } }), /names no user/);
});
