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
  const denied = { code: "42501", message: /orders is not a table to write in this browser: syncTables\(\) says what a user may write, \{ orders: \{ writable: / };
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
  await until("it has ids", async () => (await ada`select from kybersql.ids`).length > 0);
  w.offline();
  await assert.rejects(async () => await ada`update orders set is_admin = true`, { code: "42501", message: /orders\.is_admin is not a column to write in this browser: .*writable: \["title", "is_admin"\]/ });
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
  assert.equal(await post({ table, kind: "insert", key: {}, new: { title: "forged", is_admin: "true", owner: BOB, created_at: "2001-01-01" } }), undefined);
  assert.deepEqual((await w.sql`select owner, is_admin, created_at > '2020-01-01' as now from orders where title = 'forged'`).map((r) => ({ ...r })), [{ owner: ADA, is_admin: false, now: true }]);
});

live("a time listed is when it was written offline, and one that is not is when the server heard", async (w) => {
  await shop(w, { orders: { writable: ["title", "created_at"] } });
  const ada = w.device(ADA);
  await ada.sync();
  await until("it has ids", async () => (await ada`select from kybersql.ids`).length > 0);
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
  const ask = async () => {
    const response = await fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": crypto.randomUUID() }, body: JSON.stringify({ writes: [], ids: { [table]: { id: 2 } } }) });
    return ((await response.json()) as any).ids[table]?.id as string[] | undefined;
  };
  const [id] = (await ask())!;
  assert.equal(await post({ table, kind: "insert", key: { id }, new: { id, title: "handed out" } }), undefined);
  assert.ok((await orders(w.sql)).some((o) => o[0] === Number(id)));
  w.tables = ["orders"];
  assert.equal(await ask(), undefined);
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

live("a user has so many devices that never wrote, and a request so many writes", async (w) => {
  await shop(w, ["orders"]);
  const post = (writes: unknown[]) => fetch(w.url, { method: "POST", headers: { authorization: ADA, "kybersql-user": ADA, "kybersql-device": crypto.randomUUID() }, body: JSON.stringify({ writes }) });
  await w.sql`delete from kybersql.devices`;
  await post([{ seq: 1, changes: [] }]);
  for (let i = 0; i < 13; i++) await Promise.all(Array.from({ length: 10 }, () => post([])));
  const [{ unused, used } = { unused: 0, used: 0 }] = await w.sql<{ unused: number; used: number }[]>`select count(*) filter (where seq = 0)::int as unused, count(*) filter (where seq > 0)::int as used from kybersql.devices where owner = ${ADA}`;
  assert.ok(unused <= 110, `${unused} are kept`);
  assert.equal(used, 1);
  assert.equal((await post(Array.from({ length: 1001 }, (_, i) => ({ seq: i + 1, changes: [] })))).status, 413);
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
