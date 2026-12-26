// The app's own SQL on a device: the functions and views a route names, and the domains, checks, defaults and triggers
// that need them, work there with no network. What it does not name is never sent.
//
// Each test makes its own tables on the server (DDL below), syncs a device, takes its network away, uses what the
// server has, and then holds the device and the server to the same rows. `sent()` reads what a browser is sent.
import assert from "node:assert/strict";
import type { Conflict, RefusedWrite } from "../src/pglite/index.ts";
import { inspectSync } from "../src/pglite/server.ts";
import { type EitherSql, until, type World, worldOf } from "./pglite-server.ts";

const { live } = await worldOf("kyber_test_pglite_library");

const DDL = `
  create schema shop;
  -- Functions that need no table.
  create function shop.label(t text, done bool) returns text immutable language sql set search_path = '' as $$ select case when done then '[x] ' else '' end || upper(t) $$;
  create function shop.twice(n int) returns int immutable language plpgsql as $$ begin return n * 2; end $$;
  create function shop.four(n int) returns int immutable language sql return shop.twice(shop.twice(n));
  create function shop.short_id() returns text volatile language sql as $$ select substr(md5(random()::text), 1, 10) $$;
  create function shop.is_nice(t text) returns bool immutable language sql as $$ select t <> 'bad' $$;
  create function shop.is_mail(t text) returns bool immutable language sql as $$ select t like '%@%' $$;
  create domain shop.mail as text check (shop.is_mail(value));
  create type shop.mood as enum ('sad', 'happy');
  create function shop.mood_of(n int) returns shop.mood immutable language sql as $$ select case when n > 1 then 'happy'::shop.mood else 'sad'::shop.mood end $$;
  create table shop.item (id text primary key default shop.short_id(), title text not null check (shop.is_nice(title)), done bool not null default false, qty int not null default 1,
    contact shop.mail, dbl int generated always as (shop.twice(qty)) stored, cost int);
  create table shop.stock (id int primary key, words text);
  -- That read and write the tables.
  create view shop.open_items as select id, title, shop.label(title, done) as label from shop.item where not done;
  create view shop.few_open_items as select * from shop.open_items limit 5;
  create function shop.open_count() returns bigint stable language sql as $$ select count(*) from shop.open_items $$;
  create function shop.finish(i text) returns void language plpgsql as $$ begin update shop.item set done = true where id = i; end $$;
  -- The server's own, each for its own reason.
  create function shop.revoked_price() returns int language sql as $$ select 41 $$; revoke execute on function shop.revoked_price() from public;
  create function shop.stock_words() returns bigint language plpgsql as $$ begin return (select count(*) from shop.stock); end $$;
  create function shop.as_owner() returns int security definer language sql as $$ select 99 $$;
  create function shop.tells() returns void language sql as $$ select pg_notify('hook', 'sk_live') $$;
  create function shop.builds() returns void language plpgsql as $$ begin execute 'select 1'; end $$;
  create function shop.hides() returns bigint language plpgsql as $$ begin return (select count(*) from shop.U&"st\\006fck"); end $$;
  create function shop.odd_name() returns bigint language plpgsql as $$ declare "a--b" bigint; begin "a--b" := 1; return (select "a--b" + count(*) from shop.stock); end $$;
  create function shop.odd_string() returns text language plpgsql as $$ begin return E'it\\'s' || current_user || ''; end $$;
  create function shop.xml() returns xml language sql as $$ select query_to_xml('select 1', true, true, '') $$;
  create function shop.calls_owner() returns int language sql as $$ select shop.as_owner() + 1 $$;
  create function shop.costs() returns bigint language sql as $$ select sum(cost) from shop.item $$;
  create procedure shop.finish_all() language sql as $$ update shop.item set done = true $$;
  create view shop.stock_view as select words from shop.stock;
  create view shop.unshared_view as select id from shop.item;
  alter table shop.item enable row level security; create policy p on shop.item using (true);
  grant usage on schema shop to kyber_test_pglite_user; grant select (id, title, done, qty, contact, dbl), insert, update, delete on shop.item to kyber_test_pglite_user;
  grant select on shop.open_items, shop.few_open_items, shop.stock_view to kyber_test_pglite_user;

  -- Triggers.
  create function touch() returns trigger language plpgsql as $$
  begin
    new.updated_at = now(); -- when it was last changed
    return new;
  end; -- done
  $$;
  create function tidy() returns trigger language plpgsql as $$
  declare first bool := tg_op = 'INSERT';
  begin
    if new.name = '' then raise exception 'a person needs a name'; end if;
    new.email := lower(trim(new.email));
    if first then new.created_at := now(); end if;
    return new;
  end $$;
  create function count_kids() returns trigger language plpgsql as $$ begin
    update people set kids = (select count(*) from kids k where k.parent = people.id) where id = coalesce(new.parent, old.parent); return null; end $$;
  create function keep_one() returns trigger language plpgsql as $$ begin if old.name = 'keep' then raise exception 'this one stays'; end if; return old; end $$;
  create function scored() returns trigger language plpgsql security definer as $$ begin new.score := 7; return new; end $$;
  create table people (id uuid primary key default gen_random_uuid(), name text not null, email text, score int not null, kids int not null default 0, created_at timestamptz not null, updated_at timestamptz not null default '2000-01-01');
  create table kids (id uuid primary key default gen_random_uuid(), parent uuid not null references people on delete cascade, name text);
  create trigger touch before update on people for each row when (old.name is distinct from new.name or old.email is distinct from new.email) execute function touch();
  create trigger tidy before insert or update on people for each row execute function tidy();
  create trigger keep before delete on people for each row execute function keep_one();
  create trigger scored before insert on people for each row execute function scored();
  create trigger count_kids after insert or delete on kids for each row execute function count_kids();
  alter table people enable row level security; alter table kids enable row level security;
  create policy p on people using (true); create policy p on kids using (true); grant all on people, kids to kyber_test_pglite_user;`;

const made = new WeakSet<World>();
/** What a browser is given of the shop: its table, the views on it, and the functions those and the tests need. */
const ITEMS = ["shop.item", "shop.open_items", "shop.few_open_items"];
const RUNS = ["label", "twice", "four", "short_id", "is_nice", "is_mail", "mood_of", "open_count", "finish", "finish_all"].map((f) => `shop.${f}`);
const PEOPLE = ["touch", "tidy", "count_kids", "keep_one"];
/** The world with the tables above in it, empty. */
async function shop(w: World, tables: string[], functions: string[] = []): Promise<World> {
  if (!made.has(w)) await w.sql.unsafe(DDL).simple();
  made.add(w);
  await w.sql`truncate shop.item, people, kids`;
  w.tables = tables;
  w.options = { functions };
  return w;
}
/** What a browser is sent before its first rows. */
async function sent(w: World): Promise<string> {
  const got = await fetch(w.url, { headers: { authorization: "ada", "kybersql-device": crypto.randomUUID(), "kybersql-user": "ada" } });
  const reader = got.body!.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  while (!text.includes("event: rows")) text += (await reader.read()).value;
  await reader.cancel();
  return text;
}
const people = async (sql: EitherSql) => (await sql`select name, email, score, kids, created_at::text as made, updated_at::text as touched from people order by name`).map((r) => ({ ...r }) as Record<string, any>);

live("functions, views, domains, checks and defaults of the app's own work with no network", async (w) => {
  await shop(w, ITEMS, RUNS);
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  const ids = await ada<{ id: string }[]>`insert into shop.item (title) values ('milk'), ('bread') returning id`;
  assert.ok(ids.every((r) => r.id.length === 10), "a key from a function of the app's");
  await ada`insert into shop.item (id, title, qty) values ('k1', 'eggs', 3)`;
  const one = async (text: string) => Object.values((await ada.unsafe<Record<string, unknown>[]>(text))[0]!)[0];
  assert.equal(await one("select shop.label('a', true)"), "[x] A");
  assert.equal(await one("select shop.four(3)"), 12);
  assert.equal(await one("select shop.mood_of(2)"), "happy");
  assert.equal(await one("select dbl from shop.item where id = 'k1'"), 6);
  assert.deepEqual((await ada`select label from shop.few_open_items order by label`).map((r) => r.label), ["BREAD", "EGGS", "MILK"]);
  await ada`update shop.open_items set title = 'soy milk' where title = 'milk'`;
  await ada`select shop.finish('k1')`;
  assert.equal(await one("select shop.open_count()"), "2");
  await assert.rejects(async () => await ada`insert into shop.item (title) values ('bad')`, { code: "23514" });
  await assert.rejects(async () => await ada`insert into shop.item (title, contact) values ('x', 'nobody')`, { code: "23514" });
  await assert.rejects(async () => await ada`select 'nobody'::shop.mail`, { code: "23514" });
  await ada`insert into shop.item (id, title) values ('k2', 'jam')`;
  w.online();
  await ada.sync();
  assert.deepEqual(refused, []);
  const rows = async (sql: EitherSql) => [...(await sql`select id, title, done, qty, dbl from shop.item order by id`)];
  assert.deepEqual(await rows(ada), await rows(w.sql));
  assert.deepEqual((await rows(w.sql)).map((r) => [r.title, r.done]).sort(), [["bread", false], ["eggs", true], ["jam", false], ["soy milk", false]]);
  await ada`call shop.finish_all()`;
  await ada.sync();
  assert.equal((await w.sql`select from shop.item where not done`).length, 0);
});

live("what is not named is never sent, and a query that needs it says where to name it", async (w) => {
  await shop(w, ["shop.item"]);
  const none = await sent(w);
  for (const name of [...RUNS, "revoked_price", "stock", "as_owner", "sk_live", "open_items", "audit", "count_kids", "keep_one"]) assert.ok(!none.includes(`${name}(`) && !none.includes(`${name} `), `${name} is not`);
  w.options = { functions: ["shop.label", "shop.is_nice"] };
  const some = await sent(w);
  for (const name of ["shop.label", "shop.is_nice"]) assert.ok(some.includes(name), `${name} is sent`);
  for (const name of ["short_id", "twice", "is_mail", "mood", "finish", "open_items"]) assert.ok(!some.includes(name), `${name} is not`);
  const ada = w.device("ada");
  await ada.sync();
  await assert.rejects(async () => await ada`select shop.revoked_price()`, { code: "42883", message: /does not exist on this device: syncTables\(\) names the functions of yours a browser has, \{ functions \}/ });
  await assert.rejects(async () => await ada`select * from shop.stock_view`, { code: "42P01", message: /"shop.stock_view" does not exist on this device: syncTables\(\) names the tables and views/ });
  // The check is sent and still holds, and the default only the server can work out is its own to give.
  await assert.rejects(async () => await ada`insert into shop.item (id, title) values ('k', 'bad')`, { code: "23514" });
  await ada`insert into shop.item (id, title, qty) values ('k', 'fine', 4)`;
  assert.equal((await ada`select dbl from shop.item`)[0]!.dbl, null);
  await ada.sync();
  assert.equal((await ada`select dbl from shop.item`)[0]!.dbl, 8);
});

live("a name that a browser cannot have, or may not, is refused with why", async (w) => {
  await shop(w, ["shop.item"]);
  const ask = (functions: string[], tables: string[] = ["shop.item"]) => inspectSync({ client: w.as("ada"), tables, functions });
  await assert.rejects(ask(["shop.labl"]), { code: "42883", message: /there is no function shop\.labl/ });
  await assert.rejects(ask(["shop.as_owner"]), { code: "42501", message: /security definer/ });
  await assert.rejects(ask(["shop.revoked_price"]), { code: "42501", message: /not one this user may run/ });
  await assert.rejects(ask(["sum"]), { code: "42883" });
  await assert.rejects(ask([], ["shop.item", "shop.open_items"]), { code: "42883", message: /calls shop\.label, which is not among the functions/ });
  await assert.rejects(ask([], ["shop.item", "shop.stock_view"]), { code: "42P01", message: /reads shop\.stock, which is not among the tables/ });
  await assert.rejects(ask([], ["shop.item", "shop.unshared_view"]), { code: "42501" });
  await assert.rejects(ask(["shop.label"], ["shop.open_items"]), TypeError);
  await assert.rejects(ask("shop.label" as never), /functions is a list of names/);
  await assert.rejects(inspectSync({ client: w.as("ada"), tables: { "shop.item": {}, "shop.open_items": { writable: ["title"] } }, functions: ["shop.label"] }), /is a view/);
});

live("a function changed on the server is the new one on a device that connects again, and its unsent writes stay", async (w) => {
  await shop(w, ITEMS, RUNS);
  const ada = w.device("ada");
  await ada.sync();
  w.offline();
  await ada`insert into shop.item (id, title) values ('k1', 'milk')`;
  await w.sql.unsafe("create or replace function shop.label(t text, done bool) returns text immutable language sql set search_path = '' as $$ select 'new ' || t $$").simple();
  try {
    w.online();
    await ada.sync();
    assert.deepEqual([...(await ada`select label from shop.open_items`)], [{ label: "new milk" }]);
    assert.equal((await w.sql`select from shop.item`).length, 1);
  } finally {
    await w.sql.unsafe("create or replace function shop.label(t text, done bool) returns text immutable language sql set search_path = '' as $$ select case when done then '[x] ' else '' end || upper(t) $$").simple();
  }
});

live("a trigger does its work on the device at once, the server's does it again, and both agree", async (w) => {
  await shop(w, ["people"], PEOPLE);
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await ada`insert into people ${ada([{ name: "a", email: " Ada@X.org " }, { name: "b", email: null }, { name: "keep", email: null }])}`;
  // `score` is for a trigger that runs as its owner: the server's alone, so nothing is asked of the device.
  assert.deepEqual((await people(ada)).map((r) => [r.name, r.email, r.score, typeof r.made]), [["a", "ada@x.org", null, "string"], ["b", null, null, "string"], ["keep", null, null, "string"]]);
  await ada`update people set email = name || '@Y.org'`;
  assert.deepEqual((await people(ada)).map((r) => [r.email, r.touched.startsWith("2000")]), [["a@y.org", false], ["b@y.org", false], ["keep@y.org", false]]);
  await assert.rejects(async () => await ada`insert into people (name) values ('')`, /a person needs a name/);
  await assert.rejects(async () => await ada`delete from people where name = 'keep'`, /this one stays/);
  await ada`delete from people where name = 'b'`;
  w.online();
  await ada.sync();
  assert.deepEqual(refused, []);
  assert.deepEqual((await people(w.sql)).map((r) => [r.name, r.email, r.score]), [["a", "a@y.org", 7], ["keep", "keep@y.org", 7]]);
  assert.deepEqual(await people(ada), await people(w.sql));
});

live("two people who edit different columns do not conflict over what a trigger set, even where conflicts are refused", async (w) => {
  await shop(w, ["people"], PEOPLE);
  w.options.conflict = "refuse";
  await w.sql`insert into people (name, email) values ('a', 'a')`;
  const heard: (RefusedWrite | Conflict)[] = [];
  const hear = { onRefused: (r: RefusedWrite) => void heard.push(r), onConflict: (c: Conflict) => void heard.push(c) };
  const [ada, bob] = [w.device("ada", hear), w.device("bob", hear)];
  await Promise.all([ada.sync(), bob.sync()]);
  w.offline();
  await ada`update people set name = 'z'`;
  await bob`update people set email = 'NEW'`;
  w.online();
  await Promise.all([ada.sync(), bob.sync()]);
  for (const sql of [ada, bob]) await until("it holds both", async () => (await people(sql)).every((r) => r.name === "z" && r.email === "new"));
  assert.deepEqual(heard, []);
  assert.deepEqual(await people(ada), await people(w.sql));
});

live("a trigger that writes another synced table does so on the device, and the server is told of the row and not of that", async (w) => {
  await shop(w, ["people", "kids"], PEOPLE);
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  const [{ id } = { id: "" }] = await ada<{ id: string }[]>`insert into people (name) values ('p') returning id`;
  await ada`insert into kids ${ada([{ parent: id, name: "x" }, { parent: id, name: "y" }, { parent: id, name: "z" }])}`;
  await ada`delete from kids where name = 'x'`;
  assert.equal((await people(ada))[0]!.kids, 2);
  w.online();
  await ada.sync();
  assert.deepEqual(refused, []);
  assert.equal((await people(w.sql))[0]!.kids, 2);
  assert.deepEqual(await people(ada), await people(w.sql));
  // Where the other table is not synced, the trigger is the server's.
  w.tables = ["kids"];
  const bob = w.device("bob");
  await bob.sync();
  await bob`insert into kids ${bob({ parent: id, name: "w" })}`;
  await bob.sync();
  assert.equal((await people(w.sql))[0]!.kids, 3);
});

/** Makes the tables on the server, plays the story with no network, and holds the device to what the server then has, and that to what is expected. */
async function plays(w: World, ddl: string, tables: string[], story: (ada: EitherSql) => Promise<unknown>, order: string, expected: unknown[], codes: string[] = []): Promise<void> {
  await w.sql.unsafe(`${ddl}; ${tables.map((t) => `alter table ${t} enable row level security; create policy p on ${t} using (true); grant all on ${t} to kyber_test_pglite_user`).join("; ")}`).simple();
  w.tables = tables;
  w.options = { functions: (await w.sql<{ name: string }[]>`select distinct p.proname as name from pg_trigger t join pg_proc p on p.oid = t.tgfoid where t.tgrelid = any(${tables}::regclass[]) and not t.tgisinternal and not p.prosecdef`).map((f) => f.name) };
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => void refused.push(r) });
  await ada.sync();
  w.offline();
  await story(ada);
  w.online();
  await ada.sync();
  await ada.sync();
  assert.deepEqual(refused.map((r) => r.code), codes);
  for (const sql of [w.sql, ada] as EitherSql[]) assert.deepEqual((await sql.unsafe(order)).map((r) => Object.values(r)), expected);
  assert.equal((await ada`select from kybersql.changes`).length, 0);
}
const trigger = (name: string, when: string, body: string) => `create function ${name}() returns trigger language plpgsql as $$ begin ${body} end $$; create trigger ${name} ${when} execute function ${name}()`;

live("a trigger that writes its own table again leaves one row, and none of a row the server refuses", async (w) => {
  // By its name it runs before the trigger that records the write.
  await plays(
    w,
    `create table moves (id int primary key, rev int not null default 0); ${trigger("advance", "after insert on moves for each row", "update moves set id = id + 100, rev = rev + 1 where id = new.id; return null;")};
     create function picky() returns trigger security definer language plpgsql as $$ begin if new.id = 3 then raise exception 'no threes'; end if; return new; end $$; create trigger picky before insert on moves for each row execute function picky()`,
    ["moves"],
    async (ada) => {
      await ada`insert into moves (id) values (1), (2)`;
      await ada`insert into moves (id) values (3)`;
    },
    "select * from moves order by id",
    [[101, 1], [102, 1]],
    ["P0001"],
  );
});

live("a trigger on one row that writes the statement's others is played in the order it happened", async (w) => {
  await plays(
    w,
    `create table ranks (id int primary key, n int not null default 0, was int not null default 0); ${trigger("rerank", "after insert or update of n on ranks for each row", "update ranks set was = was + 1 where id <> new.id; return null;")}`,
    ["ranks"],
    async (ada) => {
      await ada`insert into ranks (id) values (1), (2), (3)`;
      await ada`update ranks set n = id`;
    },
    "select id, n from ranks order by id",
    [[1, 1], [2, 2], [3, 3]],
  );
});

live("a key that a trigger works out is the same row's on both, asked for or made up", async (w) => {
  await plays(
    w,
    `create table shifted (id int primary key, v text); ${trigger("shift", "before insert on shifted for each row", "new.id := new.id + 1; return new;")};
     create table coded (code text primary key, v text); ${trigger("code", "before insert on coded for each row", "if new.code is null then new.code := md5(random()::text); end if; return new;")}`,
    ["shifted", "coded"],
    async (ada) => {
      await ada`insert into shifted values (1, 'made')`;
      await ada`update shifted set v = 'edited' where id = 2`;
      await ada`insert into coded (v) values ('made')`;
      await ada`update coded set v = 'edited too'`;
    },
    "select id::text, v from shifted union all select length(code)::text, v from coded order by 1",
    [["2", "edited"], ["32", "edited too"]],
  );
});

live("an upsert, a null that was asked for, and an update that only a trigger makes something of", async (w) => {
  await plays(
    w,
    `create table fruit (id int primary key, label text default 'default', rev int not null default 0); insert into fruit values (1, 'x');
     ${trigger("lower_label", "before insert on fruit for each row", "new.label := lower(coalesce(new.label, 'NONE')); return new;")}; ${trigger("revise", "before update on fruit for each row", "new.rev := old.rev + 1; return new;")}`,
    ["fruit"],
    async (ada) => {
      await ada`insert into fruit values (1, 'ABC') on conflict (id) do update set label = excluded.label`;
      await ada`insert into fruit values (2, null), (3, 'Pear')`;
      await ada`insert into fruit values (3, 'Fig') on conflict do nothing`;
      await ada`update fruit set label = label where id = 3`;
    },
    "select * from fruit order by id",
    [[1, "abc", 1], [2, "none", 0], [3, "pear", 1]],
  );
});

live("an enum with no labels keeps no device from opening", async (w) => {
  await w.sql.unsafe("create type someday as enum (); create function none_yet() returns someday language sql as $$ select null::someday $$").simple();
  w.options = { functions: ["none_yet"] };
  const ada = w.device("ada");
  await ada.sync();
  assert.deepEqual((await ada`select none_yet() as n`)[0]!.n, null);
});
