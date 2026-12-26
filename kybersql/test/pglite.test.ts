// A Postgres on the device and one on the server, in step through `syncTables()`: a real Postgres with kyber, real HTTP,
// and devices that are PGlite in this process. Here, the network and conflicts; pglite-rows.test.ts has what is
// sent, and pglite-security.test.ts whose.
import assert from "node:assert/strict";
import type { Conflict, RefusedWrite, SyncStatus } from "../src/pglite/index.ts";
import { sleep } from "./helpers.ts";
import { list, titles, until, url, worldOf } from "./pglite-server.ts";

const { live, dir } = await worldOf("kyber_test_pglite");

live("reads and writes go on with no network, and sync by themselves once it is back", async (w) => {
  const [ada, bob] = [w.device("ada"), w.device("bob")];
  const id = await list(ada);
  await ada`insert into todos ${ada({ list_id: id, title: "milk" })}`;
  await ada.sync();
  await bob.sync();
  w.offline();
  await until("ada knows", () => ada.status.status === "connecting");
  await ada`insert into todos ${ada([{ list_id: id, title: "eggs" }, { list_id: id, title: "bread" }])}`;
  await ada`update todos set done = true where title = ${"milk"}`;
  await bob`insert into todos ${bob({ list_id: id, title: "salt" })}`;
  assert.deepEqual(await titles(ada), ["bread", "eggs", "milk"]);
  assert.deepEqual([...(await ada`select count(*)::int as n from todos join lists on lists.id = list_id where done`)], [{ n: 1 }]);
  assert.equal((await w.sql`select from todos`).length, 1);
  await until("both are counted", () => ada.status.unsent === 2);
  w.online();
  const all = ["bread", "eggs", "milk", "salt"];
  await until("ada has bob's", async () => String(await titles(ada)) === String(all));
  await until("bob has ada's", async () => String(await titles(bob)) === String(all));
  await until("nothing is left", () => ada.status.unsent === 0 && ada.status.status === "live" && ada.status.error === undefined);
  assert.deepEqual((await w.sql`select title, done from todos order by title`).map((t) => [t.title, t.done]), all.map((t) => [t, t === "milk"]));
});

live("a connection that went quiet without closing is given up: after a write it says nothing of, and once the network is back", async (w) => {
  const heard = new Set<() => void>();
  Object.assign(globalThis, { addEventListener: (_: string, f: () => void) => heard.add(f), removeEventListener: (_: string, f: () => void) => heard.delete(f) });
  try {
    const ada = w.device("ada");
    const id = await list(ada);
    await ada.sync();
    w.net.mute("ada");
    await w.sql`insert into todos (list_id, title) values (${id}, 'theirs')`;
    await ada`insert into todos ${ada({ list_id: id, title: "mine" })}`;
    await ada.sync();
    assert.deepEqual(await titles(ada), ["mine", "theirs"]);
    assert.equal(ada.status.error, undefined);

    w.net.mute("ada");
    await w.sql`insert into todos (list_id, title) values (${id}, 'later')`;
    await sleep(200);
    assert.equal((await titles(ada)).length, 2);
    for (const online of heard) online();
    const since = Date.now();
    await until("it follows again", async () => (await titles(ada)).length === 3);
    assert.ok(Date.now() - since < 2000);
  } finally {
    delete (globalThis as any).addEventListener;
    delete (globalThis as any).removeEventListener;
  }
});

live("a write whose rows are slow to come is waited for on the connection there is", async (w) => {
  w.options = { throttle: 7000 };
  const ada = w.device("ada");
  const id = await list(ada);
  await ada.sync();
  let away = 0;
  const following = w.device("ada", { onStatus: (s) => void (s.status === "connecting" && s.error && away++) });
  await following.sync();
  away = 0;
  await following`insert into todos ${following({ list_id: id, title: "slow" })}`;
  await following.sync({ timeout: 15_000 });
  assert.equal(away, 0);
});

live("a device closed and opened again with no network has its rows and its unsent writes", async (w) => {
  const dataDir = dir();
  const first = w.device("ada", { dataDir });
  const id = await list(first);
  await first.sync();
  w.offline();
  await first`insert into todos ${first({ list_id: id, title: "offline" })}`;
  await first.end();
  const second = w.device("ada", { dataDir });
  assert.deepEqual(await titles(second), ["offline"]);
  await until("the unsent write is counted", () => second.status.unsent === 1);
  w.online();
  await second.sync();
  assert.equal((await w.sql`select from todos where title = 'offline'`).length, 1);
});

live("a device that has never been synced says so, once it has waited", async (w) => {
  w.offline();
  await assert.rejects(async () => await w.device("ada", { initialSyncTimeout: 300 })`select 1`, { name: "ConnectionError", code: "CONNECT_TIMEOUT" });
});

live("a write whose answer was lost is made once", async (w) => {
  const dataDir = dir();
  let ada = w.device("ada", { dataDir });
  const id = await list(ada);
  await ada.sync();
  w.net.state = "deaf";
  const { posts } = w.net;
  await ada`insert into todos ${ada({ list_id: id, title: "once" })}`;
  await ada`update todos set title = 'twice?'`;
  await until("the server has had it more than once", () => w.net.posts > posts + 2);
  // And across a restart, when the device no longer knows that it was sent.
  await ada.end();
  ada = w.device("ada", { dataDir });
  await until("again", () => w.net.posts > posts + 4);
  w.online();
  await ada.sync();
  assert.deepEqual((await w.sql`select op, title from writes order by at`).map((r) => [r.op, r.title]), [["INSERT", "once"], ["UPDATE", "twice?"]]);
  assert.deepEqual(await titles(ada), ["twice?"]);
  assert.equal(ada.status.unsent, 0);
});

live("a write that arrives again while the first copy is still being made is made once", async (w) => {
  const headers = { "kybersql-device": crypto.randomUUID(), "kybersql-user": "ada", authorization: "ada", "content-type": "application/json" };
  const post = async (writes: unknown[]) => (await fetch(w.url, { method: "POST", headers, body: JSON.stringify({ writes }) })).json();
  await post([]);
  const insert = (seq: number, title: string) => ({ seq, changes: [{ table: "public.lists", kind: "insert", key: { id: crypto.randomUUID() }, new: { title, owner: "ada" } }] });
  // Different keys, so that only the write's number says they are the same.
  let answers!: Promise<unknown[]>;
  await w.sql.begin(async (tx) => {
    await tx`select from kybersql.devices where id = ${headers["kybersql-device"]} for update`;
    answers = Promise.all([post([insert(1, "a")]), post([insert(1, "b")])]);
    await until("both wait", async () => (await w.sql`select from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query like 'update kybersql.devices%'`).length === 2);
  });
  assert.deepEqual(await answers, [{ seq: 1, answers: [] }, { seq: 1, answers: [] }]);
  assert.equal((await w.sql`select from lists`).length, 1);
});

live("a refusal whose answer was lost is still heard, once", async (w) => {
  const refused: RefusedWrite[] = [];
  const ada = w.device("ada", { onRefused: (r) => refused.push(r) });
  await ada.sync();
  w.net.state = "deaf";
  const { posts } = w.net;
  await ada`insert into lists ${ada({ title: "x", owner: "bob" })}`;
  await until("sent again", () => w.net.posts > posts + 2);
  assert.equal(refused.length, 0);
  w.online();
  await ada.sync();
  assert.deepEqual(refused.map((r) => r.code), ["42501"]);
  assert.equal((await ada`select from lists`).length, 0);
});

live("two users who change different columns of a row both keep their change, and of one column, the last to arrive wins and hears of it", async (w) => {
  const conflicts: Conflict[] = [];
  const [ada, bob] = [w.device("ada"), w.device("bob", { onConflict: (c) => conflicts.push(c) })];
  const id = await list(ada);
  const [todo] = await ada<{ id: string }[]>`insert into todos ${ada({ list_id: id, title: "milk", amount: "1.0" })} returning id`;
  await ada.sync();
  await bob.sync();
  w.offline();
  await ada`update todos set title = 'oat milk', amount = 1.00`;
  await bob`update todos set done = true`;
  w.offline("bob");
  w.online();
  await ada.sync();
  w.online("bob");
  await bob.sync();
  assert.deepEqual([...(await w.sql`select title, done from todos`)], [{ title: "oat milk", done: true }]);
  assert.deepEqual(conflicts, []);
  await ada.sync();

  w.offline();
  await ada`update todos set title = 'from ada', tags = ${["a"]}`;
  await bob`update todos set title = 'from bob', tags = ${["a"]}`;
  w.offline("bob");
  w.online();
  await ada.sync();
  w.online("bob");
  await bob.sync();
  assert.deepEqual(await titles(bob), ["from bob"]);
  await ada.sync();
  assert.deepEqual(await titles(ada), ["from bob"]);
  assert.deepEqual(conflicts, [{ table: "public.todos", key: { id: todo!.id }, columns: { title: { mine: "from bob", theirs: "from ada" } } }]);
});

live("a conflict names what this device wrote to the column, whichever of the transaction's writes to the row did", async (w) => {
  const conflicts: Conflict[] = [];
  const ada = w.device("ada", { onConflict: (c) => conflicts.push(c) });
  await list(ada);
  await ada.sync();
  w.offline();
  await ada.begin(async (tx) => {
    await tx`update lists set title = 'mine'`;
    await tx`update lists set shared = false`;
  });
  await w.sql`update lists set title = 'theirs'`;
  w.online();
  await ada.sync();
  assert.deepEqual(conflicts.map((c) => c.columns), [{ title: { mine: "mine", theirs: "theirs" } }]);
});

live('conflict: "refuse" refuses the second write whole, and undoes it', async (w) => {
  w.options = { conflict: "refuse" };
  const refused: RefusedWrite[] = [];
  const [ada, bob] = [w.device("ada"), w.device("bob", { onRefused: (r) => refused.push(r) })];
  const id = await list(ada);
  await ada`insert into todos ${ada([{ list_id: id, title: "one" }, { list_id: id, title: "two" }])}`;
  await ada.sync();
  await bob.sync();
  w.offline();
  await ada`update todos set title = 'one, by ada' where title = 'one'`;
  await bob.begin(async (tx) => {
    await tx`update todos set title = 'one, by bob' where title = 'one'`;
    await tx`update todos set done = true where title = 'two'`;
  });
  await bob`delete from todos where title = 'one, by bob'`;
  await bob`update todos set due = ${new Date(0)} where title = 'two'`;
  w.offline("bob");
  w.online();
  await ada.sync();
  w.online("bob");
  await bob.sync();
  assert.deepEqual(refused.map((r) => [r.code, r.column]), [["40001", "title"], ["40001", "title"]]);
  assert.deepEqual([...(await bob`select title, done, due is not null as due from todos order by title`)], [{ title: "one, by ada", done: false, due: false }, { title: "two", done: false, due: true }]);
});

live("a deleted row stays deleted, whoever updates it after", async (w) => {
  const refused: RefusedWrite[] = [];
  const [ada, bob] = [w.device("ada"), w.device("bob", { onRefused: (r) => refused.push(r) })];
  const id = await list(ada);
  await ada`insert into todos ${ada({ list_id: id, title: "milk" })}`;
  await ada.sync();
  await bob.sync();
  w.offline();
  await ada`delete from todos`;
  await bob`update todos set title = 'mine'`;
  w.offline("bob");
  w.online();
  await ada.sync();
  w.online("bob");
  await bob.sync();
  assert.deepEqual([refused.map((r) => r.code), await titles(bob), (await w.sql`select from todos`).length], [["02000"], [], 0]);
  assert.deepEqual([refused[0]!.writes[0]!.kind, refused[0]!.writes[0]!.values, refused[0]!.writes[0]!.previous], ["update", { title: "mine" }, { title: "milk" }]);
});

live("a unique value taken meanwhile is the server's to give: the write is refused, and the rest stands", async (w) => {
  const refused: RefusedWrite[] = [];
  const [ada, bob] = [w.device("ada"), w.device("bob", { onRefused: (r) => refused.push(r) })];
  const id = await list(ada);
  await ada.sync();
  await bob.sync();
  w.offline();
  await ada`insert into todos ${ada({ list_id: id, title: "ada's", slug: "taken" })}`;
  await bob`insert into todos ${bob({ list_id: id, title: "bob's", slug: "taken" })}`;
  await bob`insert into todos ${bob({ list_id: id, title: "another" })}`;
  w.offline("bob");
  w.online();
  await ada.sync();
  w.online("bob");
  await bob.sync();
  assert.deepEqual([refused.map((r) => [r.code, r.constraint]), await titles(bob)], [[["23505", "todos_slug_key"]], ["ada's", "another"]]);
});

live("a device that missed nothing is sent nothing again", async (w) => {
  const dataDir = dir();
  const ada = w.device("ada", { dataDir });
  await list(ada);
  await ada.sync();
  const [device] = await ada`select id, tag, (shape::json)->>'hash' as hash from kybersql.device`;
  await ada.end();
  const first = async (tag: string) => {
    const abort = new AbortController();
    const response = await fetch(w.url, { headers: { authorization: "ada", "kybersql-user": "ada", "kybersql-device": device!.id, "kybersql-shape": device!.hash, "last-event-id": tag }, signal: abort.signal });
    const { value } = await response.body!.getReader().read();
    abort.abort();
    return new TextDecoder().decode(value).split("\n")[0];
  };
  assert.equal(await first(device!.tag), "event: ack");
  assert.equal(await first("other"), "event: rows");
  await w.sql`update lists set title = 'changed'`;
  assert.equal(await first(device!.tag), "event: rows");
});

live("many sync() at once, and more than one request holds, all arrive", async (w) => {
  const ada = w.device("ada");
  await ada.sync();
  w.net.posts = 0;
  await Promise.all(Array.from({ length: 250 }, () => ada.sync()));
  assert.ok(w.net.posts <= 4, `${w.net.posts} requests`);
  w.offline();
  for (const t of ["a", "b"]) await ada`insert into lists ${ada({ title: t.repeat(600_000) })}`;
  w.online();
  await ada.sync();
  assert.equal((await w.sql`select from lists`).length, 2);
});

live("forget() keeps what is unsent unless it is forced to lose it, then leaves nothing", async (w) => {
  const dataDir = dir();
  const ada = w.device("ada", { dataDir });
  await ada.sync();
  w.offline();
  await list(ada);
  await assert.rejects(ada.forget(), { code: "UNSENT_WRITES" });
  assert.equal((await ada`select from lists`).length, 1);
  await ada.forget({ force: true });
  assert.equal(ada.status.status, "closed");
  await assert.rejects(async () => await ada`select 1`, { name: "ConnectionError" });
  const again = w.device("ada", { dataDir, initialSyncTimeout: 300 });
  await assert.rejects(async () => await again`select from lists`, { code: "CONNECT_TIMEOUT" });
});

live("a write made as forget() runs is refused or kept, never lost, and the next user finds no table of the last one's", async (w) => {
  const dataDir = dir();
  const ada = w.device("ada", { dataDir });
  await ada.sync();
  await ada.unsafe("create table drafts (body text); create schema mine; create table mine.notes (body text)");
  w.offline();
  // Whichever comes first: a write that was made keeps forget() from running, and one that comes too late is told so.
  const write = (title: string) => ada`insert into lists ${ada({ title })}`.execute();
  const [before, gone, after] = await Promise.allSettled([write("before"), ada.forget(), write("after")]);
  const kept = [before, after].filter((x) => x.status === "fulfilled").length;
  assert.equal(gone.status, kept ? "rejected" : "fulfilled");
  if (kept) {
    assert.equal((await ada`select from lists`).length, kept);
    await ada.forget({ force: true });
  }
  const bob = w.device("bob", { dataDir });
  w.online();
  await bob.sync();
  for (const table of ["drafts", "mine.notes"]) await assert.rejects(async () => await bob.unsafe(`select from ${table}`), { code: "42P01" });
});

live("whatever the network does, every device and the server come to the same rows, and no write is made twice", async (w) => {
  // A seed, so that a failure can be run again.
  let seed = Number(process.env.KYBER_PGLITE_SEED ?? Math.floor(Math.random() * 1e9));
  const said = seed;
  const random = (n: number) => ((seed = (seed * 48271) % 2147483647), seed % n);
  const problems: SyncStatus[] = [];
  const users = ["ada", "bob", "cyd"];
  const devices = users.map((u) => w.device(u, { onRefused() {}, onStatus: (s) => s.status === "error" && problems.push(s) }));
  const id = await list(devices[0]!);
  await devices[0]!.sync();
  for (const d of devices) await d.sync();
  let made = 0;
  for (let i = 0; i < 250; i++) {
    const d = devices[random(devices.length)]!;
    const rows = await d<{ id: string }[]>`select id from todos order by id`;
    const some = rows[random(rows.length || 1)]?.id ?? null;
    const what = random(12);
    if (what < 4) await d`insert into todos ${d({ list_id: id, title: `n${++made}`, slug: random(3) ? null : `s${random(20)}` })}`.catch((e) => assert.equal(e.code, "23505"));
    else if (what < 7) await d`update todos set title = ${`t${i}`} where id = ${some}`;
    else if (what < 8) await d`update todos set done = not done, slug = null where id = ${some}`;
    else if (what < 9) await d`delete from todos where id = ${some}`;
    else if (what < 10) await d.begin(async (tx) => (await tx`update todos set amount = ${i} where id = ${some}`, await tx`insert into todos ${tx({ list_id: id, title: `n${++made}` })}`));
    else w.net.state = (["up", "up", "down", "deaf"] as const)[random(4)]!;
    if (w.net.state === "down") w.offline();
    if (!random(4)) await sleep(random(30));
  }
  w.online();
  for (const d of devices) await d.sync();
  for (const d of devices) await d.sync();
  const text = "select id::text, title, done, slug, amount::text from todos order by id";
  const truth = [...(await w.sql.unsafe(text))];
  for (const [i, d] of devices.entries()) {
    assert.deepEqual([...(await d.unsafe(text))], truth, `${users[i]}, seed ${said}`);
    assert.deepEqual([d.status.unsent, (await d`select from kybersql.changes`).length, (await d`select from kybersql.base`).length], [0, 0, 0], `seed ${said}`);
  }
  assert.deepEqual([...(await w.sql`select title from writes where op = 'INSERT' group by title having count(*) > 1`)], [], `seed ${said}`);
  assert.deepEqual(problems, [], `seed ${said}`);
});

live("sync() tries at once, however long the device was to wait before it tried again", async (w) => {
  const ada = w.device("ada");
  await ada.sync();
  w.offline();
  await list(ada);
  // Long enough that it tries every few seconds only.
  await sleep(8000);
  w.online();
  const from = Date.now();
  await ada.sync();
  assert.ok(Date.now() - from < 1500, `${Date.now() - from} ms`);
});
