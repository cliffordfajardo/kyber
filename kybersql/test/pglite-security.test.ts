// Whose rows a device is sent, and whose it may write, through `syncTables()`: row-level security in both directions, and requests no device would send.
import assert from "node:assert/strict";
import type { RefusedWrite } from "../src/pglite/index.ts";
import { syncTables } from "../src/pglite/server.ts";
import { sleep } from "./helpers.ts";
import { list, titles, until, url, World, worldOf } from "./pglite-server.ts";

const { live, dir } = await worldOf("kyber_test_pglite_security");

live("a user receives no row a policy hides, and loses one a policy takes back", async (w) => {
  const [ada, bob] = [w.device("ada"), w.device("bob")];
  const [open, hidden] = [await list(ada, true), await list(ada, false)];
  await ada`insert into todos ${ada([{ list_id: open, title: "open" }, { list_id: hidden, title: "hidden" }])}`;
  await ada.sync();
  await bob.sync();
  assert.deepEqual(await titles(bob), ["open"]);
  assert.equal((await bob`select from kybersql.base`).length, 0);
  await ada`update lists set shared = not shared`;
  await ada.sync();
  await bob.sync();
  assert.deepEqual(await titles(bob), ["hidden"]);
  // While he was away, too.
  w.offline();
  await sleep(50);
  await w.sql`update lists set shared = false`;
  w.online();
  await bob.sync();
  assert.deepEqual([await titles(bob), (await bob`select from lists`).length], [[], 0]);
});

live("a user changes no row a policy forbids: each is refused, undone and named, and what follows still goes", async (w) => {
  const refused: RefusedWrite[] = [];
  const [ada, bob] = [w.device("ada"), w.device("bob", { onRefused: (r) => refused.push(r) })];
  const id = await list(ada);
  await ada`insert into todos ${ada({ list_id: id, title: "ada's" })}`;
  await ada.sync();
  await bob.sync();
  await bob`update lists set title = 'bob was here'`;
  await bob`delete from lists`;
  await bob`insert into lists ${bob({ title: "for ada", owner: "ada" })}`;
  await bob`insert into lists ${bob({ title: "his own" })}`;
  await bob.sync();
  assert.deepEqual(refused.map((r) => [r.code, r.writes[0]!.kind, r.writes[0]!.table]), [["42501", "update", "public.lists"], ["42501", "delete", "public.lists"], ["42501", "insert", "public.lists"]]);
  assert.deepEqual((await bob`select title from lists order by title`).map((l) => l.title), ["his own", "home"]);
  assert.deepEqual(await titles(bob), ["ada's"]);
  assert.deepEqual((await w.sql`select owner, title from lists order by title`).map((l) => [l.owner, l.title]), [["bob", "his own"], ["ada", "home"]]);
});

live("a device that writes its own requests gets no further than the policies", async (w) => {
  const ada = w.device("ada");
  const id = await list(ada, false);
  await ada`insert into todos ${ada({ list_id: id, title: "ada's" })}`;
  await ada.sync();
  const [todo] = await w.sql`select id from todos`;
  const device = crypto.randomUUID();
  let seq = 0;
  const post = async (changes: unknown, headers: Record<string, string> = {}) => {
    const response = await fetch(w.url, { method: "POST", headers: { authorization: "bob", "kybersql-user": "bob", "kybersql-device": device, "content-type": "application/json", ...headers }, body: JSON.stringify({ writes: [{ seq: ++seq, changes }] }) });
    return [response.status, response.status === 200 ? ((await response.json()) as any).answers[0]?.refused?.code : undefined];
  };
  const row = { table: "public.todos", key: { id: todo!.id } };
  assert.deepEqual(await post([{ ...row, kind: "update", new: { title: "x" }, old: { title: "ada's" } }]), [200, "02000"]);
  assert.deepEqual(await post([{ ...row, kind: "delete", old: { title: "?" } }]), [200, undefined]);
  assert.deepEqual(await post([{ table: "public.todos", kind: "insert", key: {}, new: { list_id: id, title: "x" } }]), [200, "42501"]);
  assert.deepEqual(await post([{ table: "public.secrets", kind: "insert", key: {}, new: { id: "1" } }]), [200, "42P01"]);
  assert.deepEqual(await post([{ table: "kybersql.devices", kind: "delete", key: { id: device } }]), [200, "42P01"]);
  assert.deepEqual(await post([{ ...row, kind: "update", new: { 'title" = (select words from secrets) --': "x" } }]), [200, "42703"]);
  assert.deepEqual(await post([{ ...row, kind: "update", new: { shout: "x" } }]), [200, "428C9"]);
  assert.deepEqual(await post([{ ...row, kind: "truncate" }]), [200, "42703"]);
  assert.deepEqual(await post([{ ...row, kind: "update", new: { title: { toString: 1 } } }]), [400, undefined]);
  assert.deepEqual(await post([], { "kybersql-user": "ada" }), [403, undefined]);
  assert.deepEqual(await post([], { authorization: "" }), [401, undefined]);
  // Ada's own device, by its id, as bob.
  const [{ id: hers }] = (await ada`select id from kybersql.device`) as any;
  assert.deepEqual(await post([], { "kybersql-device": hers }), [403, undefined]);
  assert.deepEqual(await post([], { "kybersql-device": "x" }), [400, undefined]);
  // No SQL of a form's: a page of another origin cannot send the headers without leave.
  assert.equal((await fetch(w.url, { method: "POST", headers: { authorization: "bob" }, body: "{}" })).status, 400);
  assert.deepEqual([...(await w.sql`select title from todos`)], [{ title: "ada's" }]);
});

live("what one user wrote offline never goes out as the next", async (w) => {
  const dataDir = dir();
  const ada = w.device("ada", { dataDir });
  await ada.sync();
  w.offline();
  await list(ada);
  await ada.end();
  w.online();
  const bob = w.device("bob", { dataDir });
  await until("the server turns it away", () => bob.status.status === "error");
  assert.match(String(bob.status.error), /another user/);
  assert.equal((await w.sql`select from lists`).length, 0);
  await bob.end();
  const again = w.device("ada", { dataDir });
  await again.sync();
  assert.deepEqual((await w.sql`select owner from lists`).map((l) => l.owner), ["ada"]);
});

live("what it cannot serve, it refuses with the reason", async (w) => {
  const request = () => new Request("http://x/sync", { headers: { "kybersql-device": crypto.randomUUID(), "kybersql-user": "ada" } });
  const as = w.as("ada");
  const nobody = new Request("http://x/sync", { headers: { "kybersql-device": crypto.randomUUID() } });
  await assert.rejects(syncTables(nobody, { client: as, tables: ["lists"] } as never), /takes the user/);
  await assert.rejects(syncTables(request(), { client: w.sql, user: "ada", tables: ["lists"] }), /row-level security, which postgres goes past\. .*client: sql\.as/);
  await assert.rejects(syncTables(request(), as as never), /client: sql\.as/);
  await assert.rejects(syncTables(request(), { client: as, user: "ada", tables: ["secrets"] }), /nothing says whose the rows of secrets are/);
  await assert.rejects(syncTables(request(), { client: as, user: "ada", tables: ["nowhere"] }), { code: "42P01" });
  await assert.rejects(syncTables(request(), { client: as, user: "ada", tables: [] }), TypeError);
  await assert.rejects(syncTables(request(), { client: as, user: "ada", tables: { lists: as`select * from lists` } as never }), /lists takes \{ where, columns, writable, deletable \}/);
  await assert.rejects(syncTables(request(), { client: as, user: "ada", tables: { lists: { columns: ["title"] } } }), /key id is not among its columns/);
  assert.equal((await syncTables(new Request("http://x/sync"), { client: as, user: "ada", tables: ["lists"] })).status, 400);
  // What is no device's request is the sender's fault and not the server's.
  const headers = { "kybersql-device": crypto.randomUUID(), "kybersql-user": "ada" };
  assert.equal((await syncTables(new Request("http://x/sync", { headers: { ...headers, "kybersql-user": "%ZZ" } }), { client: as, user: "ada", tables: ["lists"] })).status, 400);
  for (const change of [null, "x", { table: "public.lists", kind: "insert", key: {}, new: null }, { table: "public.lists", kind: "delete", key: {}, old: 1 }]) {
    const body = JSON.stringify({ writes: [{ seq: 1, changes: [change] }] });
    assert.equal((await syncTables(new Request("http://x/sync", { method: "POST", headers, body }), { client: as, user: "ada", tables: ["lists"] })).status, 400);
  }
  // Told apart before anything of it is written.
  const id = crypto.randomUUID();
  const good = { seq: 1, changes: [{ table: "public.lists", kind: "insert", key: { id }, new: { id, title: "x" } }] };
  for (const up of [{ writes: [good], ids: { "public.counters": null } }, { writes: [good, { seq: 2 }] }, { writes: [good, { seq: 2, changes: [{ ...good.changes[0], needs: "1" }] }] }])
    assert.equal((await syncTables(new Request("http://x/sync", { method: "POST", headers, body: JSON.stringify(up) }), { client: as, user: "ada", tables: ["lists"] })).status, 400);
  assert.equal((await w.sql`select from lists`).length, 0);
});

live("a device is served where the request is of the user it names, whatever else of that user's the settings hold", async (w) => {
  const ask = async (named: string, session: string) => {
    const headers = { "kybersql-device": crypto.randomUUID(), ...(named && { "kybersql-user": encodeURIComponent(named) }) };
    const abort = new AbortController();
    // Bob is in Ada's organization, whose id is hers.
    const client = w.sql.as({ role: "kyber_test_pglite_user", settings: { "app.user_id": session, "app.org_id": "ada" } });
    const { status } = await syncTables(new Request("http://x/sync", { headers, signal: abort.signal }), { client, user: session, tables: ["lists"] });
    abort.abort();
    return status;
  };
  assert.deepEqual([await ask("ada", "ada"), await ask("ada", "bob"), await ask("", "ada"), await ask("zoë", "zoë")], [200, 403, 403, 200]);
});

live("a fetch handler serves it too: a stream for a GET, the answers for a POST", async (w) => {
  const id = crypto.randomUUID();
  const headers = { "kybersql-device": id, "kybersql-user": encodeURIComponent("ada é") };
  const as = w.as("ada é");
  const abort = new AbortController();
  const response = await syncTables(new Request("http://x/sync", { headers, signal: abort.signal }), { client: as, user: "ada é", tables: ["lists"] });
  const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  const read = async (what: string) => {
    while (!text.includes(what)) text += (await reader.read()).value;
  };
  await read('event: ack\ndata: {"seq":0}');
  const row = crypto.randomUUID();
  const body = JSON.stringify({ writes: [{ seq: 1, changes: [{ table: "public.lists", kind: "insert", key: { id: row }, new: { id: row, title: "x" } }] }] });
  const posted = await syncTables(new Request("http://x/sync", { method: "POST", headers, body }), { client: as, user: "ada é", tables: { lists: { writable: ["title"] } } });
  assert.deepEqual(await posted.json(), { seq: 1, answers: [] });
  await read('event: ack\ndata: {"seq":1}');
  assert.ok(text.indexOf(`"${row}"`) > 0 && text.indexOf(`"${row}"`) < text.indexOf('{"seq":1}'), "the change comes before the word that it is all here");
  abort.abort();
});

live("a role that cannot make kybersql.devices is told what to run", async (w) => {
  await w.sql.unsafe("do $$ begin create role kyber_test_pglite_plain login; exception when duplicate_object or unique_violation then null; end $$; grant kyber_test_pglite_user to kyber_test_pglite_plain").simple();
  const v = await World.make(url!, "kyber_test_pglite_plain");
  const { postgres } = await import("../src/index.ts");
  const plain = postgres(url!.replace(/\/\/[^@]*@/, "//kyber_test_pglite_plain@").replace(/\/[^/]*$/, "/kyber_test_pglite_plain"));
  try {
    const as = plain.as({ role: "kyber_test_pglite_user", settings: { "app.user_id": "ada" } });
    const request = new Request("http://x/sync", { headers: { "kybersql-device": crypto.randomUUID(), "kybersql-user": "ada" } });
    await assert.rejects(syncTables(request, { client: as, user: "ada", tables: ["lists"] }), /Run this as a role that can[\s\S]*create table if not exists kybersql\.devices/);
  } finally {
    await plain.end();
    await v.end();
  }
});
