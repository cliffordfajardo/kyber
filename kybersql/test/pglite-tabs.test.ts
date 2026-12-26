// Several tabs on one database: the election, the worker that runs it and the channel between them (pglite-browser.ts).
import assert from "node:assert/strict";
import { mock } from "node:test";
import { deferred } from "../src/pglite/sql.ts";
import { sleep } from "./helpers.ts";
import { tabs, threads } from "./pglite-browser.ts";
import { list, titles, until, worldOf } from "./pglite-server.ts";

const { live, dir } = await worldOf("kyber_test_pglite_tabs");

live("tabs share one database, see each other's writes, and outlive the one that ran it", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one);
    await one`insert into todos ${one({ list_id: id, title: "from one" })}`;
    let seen = 0;
    await two`select title from todos`.watch({ onValue: (rows) => (seen = rows.length) });
    assert.deepEqual(await titles(two), ["from one"]);
    assert.equal(threads.size, 1);
    await one`insert into todos ${one({ list_id: id, title: "again" })}`;
    await until("two is told", () => seen === 2);
    await assert.rejects(two`insert into todos ${two({ list_id: id, title: "" })}`, { name: "PostgresError", code: "23514" });
    // Asked as the worker closes and before there is another, whatever had not begun is run by the next, once.
    const ending = one.end();
    await Promise.all(["a", "b", "c"].map((title) => two`insert into todos ${two({ list_id: id, title })}`));
    await ending;
    await two`insert into todos ${two({ list_id: id, title: "d" })}`;
    await until("two runs it now", () => seen === 6);
    await two.sync();
    assert.deepEqual((await w.sql`select title from todos order by title`).map((t) => t.title), ["a", "again", "b", "c", "d", "from one"]);
    assert.equal(two.status.status, "live");
    await two.end();
    await until("no worker is left", () => threads.size === 0);
  }));

live("a tab that goes while it waits to begin a transaction leaves the others to go on", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    const id = await list(one);
    await two`select from lists`;
    const go = deferred();
    const first = one.begin(async (tx) => (await tx`insert into todos ${tx({ list_id: id, title: "kept" })}`, await go.promise));
    await sleep(100);
    const waits = assert.rejects(two.begin(() => assert.fail("it had ended")), { code: "CONNECTION_ENDED" });
    await sleep(100);
    await two.end();
    await waits;
    go.resolve();
    await first;
    assert.deepEqual(await Promise.race([titles(one), sleep(5000)]), ["kept"]);
  }));

live("a tab whose own lock is slow to come is not taken for one that has gone", (w) =>
  tabs(w, dir(), async (tab) => {
    const one = tab();
    const id = await list(one);
    const { locks } = navigator;
    const request: any = locks.request;
    const slow = mock.method(locks, "request", async (...args: any[]) => (await sleep(200), request.apply(locks, args)));
    const two = tab();
    await two.begin(async (tx) => void (await tx`insert into todos ${tx({ list_id: id, title: "two's" })}`)).finally(() => slow.mock.restore());
    assert.deepEqual(await titles(one), ["two's"]);
  }));

live("a read whose answer is lost with its tab is asked again, and what it writes is written once", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    await one.sync();
    await one.unsafe("create table notes (n int); create function note() returns int language sql as 'insert into notes values (1) returning n'");
    await two`select 1`;
    for (const worker of threads) worker.mute();
    const read = two`select count(*)::int as n from notes where ${true}`;
    const plain = two.unsafe<{ n: number }[]>("select 2 as n");
    const lost = { name: "ConnectionError", code: "CONNECTION_CLOSED" };
    const writes = [two`select note()`, two.unsafe("select 1; insert into notes values (1)")].map((q) => assert.rejects(q.execute(), lost));
    await Promise.race([Promise.all([read, plain]), sleep(500)]);
    await one.end();
    await Promise.all(writes);
    assert.deepEqual([(await read)[0]!.n, (await plain)[0]!.n], [2, 2]);
    assert.equal((await two`select from notes`).length, 2);
  }));

live("forget() in one tab is answered there, ends the others, and leaves nothing for the next", (w) =>
  tabs(w, dir(), async (tab) => {
    const [one, two] = [tab(), tab()];
    await list(one);
    await two`select from lists`;
    w.offline();
    await until("offline", () => two.status.status === "connecting");
    await two`insert into lists ${two({ title: "unsent" })}`;
    await assert.rejects(two.forget(), { code: "UNSENT_WRITES" });
    // Refused, it goes on.
    assert.equal((await two`select from lists`).length, 2);
    await two.forget({ force: true });
    await until("one has ended", () => one.status.status === "closed");
    await assert.rejects(one`select 1`, { code: "CONNECTION_ENDED" });
    await until("its worker has gone", () => threads.size === 0);
    w.online();
    const next = tab();
    assert.equal((await next`select from kybersql.changes`).length, 0);
    await next.sync();
    await sleep(0);
    assert.equal((await next`select from lists where title = 'unsent'`).length, 0);
  }));

live("what another tab waits to write as forget() runs is not there for the next user, nor is a large object", async (w) => {
  const dataDir = dir();
  await tabs(w, dataDir, async (tab) => {
    const [one, two] = [tab(), tab()];
    await one.sync();
    await two.sync();
    await one`select lo_from_bytea(34567, 'private'::bytea)`;
    const [begun, release] = [deferred<void>(), deferred<void>()];
    const tx = one.begin(async (tx) => (await tx`select 1`, begun.resolve(), await release.promise));
    await begun.promise;
    const forgotten = two.forget();
    await sleep(50);
    const late = assert.rejects(async () => await one.unsafe("create table drafts as select 'private' as words"));
    await sleep(50);
    release.resolve();
    await Promise.all([tx, forgotten, late]);
  });
  const bob = w.device("bob", { dataDir });
  await bob.sync();
  assert.deepEqual([...(await bob`select to_regclass('drafts') as drafts, (select count(*)::int from pg_largeobject_metadata) as objects`)], [{ drafts: null, objects: 0 }]);
});
