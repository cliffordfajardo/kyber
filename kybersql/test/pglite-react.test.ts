// `useLive` (pglite/react.ts) in React's own renderer, on a device and the server it follows.
import assert from "node:assert/strict";
import { mock } from "node:test";
import { count, desc, eq } from "drizzle-orm";
import { boolean, pgTable, text } from "drizzle-orm/pg-core";
import { Window } from "happy-dom";
import { live as liveDrizzle } from "../src/drizzle.ts";
import { drizzle } from "../src/pglite/drizzle.ts";
import { postgres, type PgliteSql } from "../src/pglite/index.ts";
import type { LiveState } from "../src/pglite/react.ts";
import { sleep } from "./helpers.ts";
import { list, worldOf } from "./pglite-server.ts";

const window = new Window();
Object.assign(globalThis, { window, document: window.document, IS_REACT_ACT_ENVIRONMENT: true });
const { act, createElement, StrictMode } = await import("react");
const { createRoot } = await import("react-dom/client");
const { renderToString } = await import("react-dom/server");
const { useLive } = await import("../src/pglite/react.ts");

const { live } = await worldOf("kyber_test_pglite_react");
type Row = { title: string };

/** A component on a page of its own, and what it shows. */
function page<P extends object>(component: (props: P) => any) {
  const element = window.document.createElement("div");
  const root = createRoot(element as never);
  const shows = async (text: string) => {
    for (let i = 0; i < 200 && element.textContent !== text; i++) await act(() => sleep(25));
    assert.equal(element.textContent, text);
  };
  return { shows, render: (props: P) => act(() => root.render(createElement(StrictMode, null, createElement(component, props)))), unmount: () => act(() => root.unmount()) };
}
const show = ({ data, status, error }: LiveState<Row[]>) => `${status}:${data?.map((r) => r.title).join(",") ?? ""}${error ? `:${(error as { code?: string }).code}` : ""}`;

live("a component shows a query written in place, its changes, and another when its values are others", async (w) => {
  const ada = w.device("ada");
  await list(ada);
  let renders = 0;
  let datas = new Set<unknown>();
  const { render, shows, unmount } = page(({ title, sql = ada }: { title: string | null; sql?: PgliteSql }) => {
    renders++;
    const state = useLive(title !== null && sql<Row[]>`select title from lists where title <> ${title} order by title`);
    datas.add(state.data);
    return show(state);
  });
  await render({ title: "x" });
  await shows("live:home");
  const quiet = renders;
  datas = new Set();
  await render({ title: "x" });
  await act(() => sleep(100));
  assert.ok(renders <= quiet + 2, "a render does not start another");
  assert.equal(datas.size, 1, "the same rows are the same array");

  await act(async () => void (await ada`insert into lists ${ada({ title: "again" })}`));
  await shows("live:again,home");
  await w.sql`insert into lists (owner, title) values ('ada', 'theirs')`;
  await shows("live:again,home,theirs");
  w.offline();
  await act(async () => void (await ada`delete from lists where title = 'theirs'`));
  await shows("live:again,home");
  await render({ title: "home" });
  await shows("live:again");
  await render({ title: null });
  await shows("connecting:");
  w.online();
  const bob = w.device("bob");
  await bob.sync();
  await render({ title: "home", sql: bob });
  await shows("live:");
  await unmount();
});

live("components that read one query share it, and the last to go ends it", async (w) => {
  const ada = w.device("ada");
  await list(ada);
  const seen = new Set<unknown>();
  const One = () => {
    const { data } = useLive(ada<Row[]>`select title from lists where 1 = ${1}`);
    if (data) seen.add(data);
    return data ? "yes " : "no ";
  };
  const { render, shows, unmount } = page(({ n }: { n: number }) => Array.from({ length: n }, (_, i) => createElement(One, { key: i })));
  await render({ n: 3 });
  await shows("yes yes yes ");
  assert.equal(seen.size, 1);
  await render({ n: 1 });
  await act(async () => void (await ada`insert into lists ${ada({ title: "more" })}`));
  await shows("yes ");
  await act(() => sleep(200));
  assert.equal(seen.size, 2);
  await unmount();
  await sleep(20);
  await ada`insert into lists ${ada({ title: "unseen" })}`;
  await sleep(200);
  assert.equal(seen.size, 2);
});

live("a component shows an ORM's query, a new one at every render, and starts it once", async (w) => {
  const ada = w.device("ada");
  await list(ada);
  const lists = pgTable("lists", { title: text().notNull(), shared: boolean() });
  // The same table to Postgres, its title read otherwise.
  const loud = pgTable("lists", { title: text().$type<"loud">().notNull(), shared: boolean() });
  loud.title.mapFromDriverValue = (x) => String(x).toUpperCase() as "loud";
  const db = drizzle(ada, { schema: { lists } });
  let started = 0;
  const sql = Object.assign(Object.create(ada) as PgliteSql, { watch: (...args: [any, any]) => (started++, ada.watch(...args)) });
  const { render, shows, unmount } = page(({ title, on = sql }: { title: string | false; on?: PgliteSql }) => {
    const rows = useLive(title !== false && liveDrizzle(db.select({ title: lists.title }).from(lists).where(eq(lists.title, title))), on);
    const total = useLive(liveDrizzle(db.select({ n: count() }).from(lists)), on);
    const last = useLive(liveDrizzle(db.query.lists.findFirst({ orderBy: desc(lists.title), where: eq(lists.shared, true) })), on);
    return `${show(rows)} ${total.data?.[0]?.n} ${last.status}:${last.data?.title}`;
  });
  await render({ title: "home" });
  await shows("live:home 1 live:home");
  const before = started;
  for (let i = 0; i < 5; i++) await render({ title: "home" });
  await act(async () => void (await ada`insert into lists ${ada({ title: "zoo", shared: true })}`));
  await shows("live:home 2 live:zoo");
  assert.equal(started, before, "a render does not start another");
  await render({ title: "zoo" });
  await shows("live:zoo 2 live:zoo");
  await render({ title: false });
  await act(async () => void (await ada`delete from lists`));
  await shows("connecting: 0 live:undefined");
  await unmount();

  await list(ada);
  const Reads = ({ of }: { of: typeof lists }) => useLive(liveDrizzle(db.select({ title: of.title }).from(of)), ada).data?.map((r) => r.title).join() ?? "";
  const two = page(() => [createElement(Reads, { of: lists, key: 1 }), createElement(Reads, { of: loud as never, key: 2 })] as any);
  await two.render({});
  await two.shows("homeHOME");
  await two.unmount();
  assert.throws(() => renderToString(createElement(() => show((useLive as any)(liveDrizzle(db.select().from(lists)))))), /names no client/);
});

live("what fails is said, a value that is undefined too, and a new reader tries again", async (w) => {
  const ada = w.device("ada");
  await ada.sync();
  const { render, shows, unmount } = page(({ text, value = 1, twice }: { text: string; value?: any; twice?: boolean }) => {
    const Read = () => show(useLive(text ? ada.unsafe<Row[]>(text) : (ada<Row[]>`select ${value} as title` as any)));
    return createElement(Reads, { Read, twice });
  });
  const Reads = ({ Read, twice }: { Read: () => any; twice: boolean | undefined }) => [Read(), twice && createElement(Read, { key: 2 })] as any;
  await render({ text: "select title from later" });
  await shows("error::42P01");
  await ada.unsafe("create table later (title text); insert into later values ('here')");
  await render({ text: "select title from later", twice: true });
  await shows("live:herelive:here");
  await render({ text: "", value: null });
  await shows("live:");
  await unmount();
  const missing = page(() => show(useLive(ada<Row[]>`select title from lists where title = ${undefined as never}`)));
  await missing.render({});
  await missing.shows("error::UNDEFINED_VALUE");
  await missing.unmount();
});

live("a device with no tables yet shows why, and its rows once there is a network", async (w) => {
  w.offline();
  await w.sql`insert into lists (owner, title) values ('ada', 'first')`;
  const ada = w.device("ada", { initialSyncTimeout: 200 });
  const { render, shows, unmount } = page(() => show(useLive(ada<Row[]>`select title from lists`)));
  await render({});
  await shows("connecting:");
  await shows("connecting::CONNECT_TIMEOUT");
  w.online();
  await shows("live:first");
  await unmount();
});

live("a page rendered on a server makes its client there, and waits for nothing", async () => {
  const problems = mock.method(console, "error", () => {});
  const sql = postgres("/api/sync", { pglite: { user: "ada" } });
  assert.equal(renderToString(createElement(() => show(useLive(sql<Row[]>`select title from lists`)))), "connecting:");
  await assert.rejects(sql`select 1`.execute(), { name: "TypeError", message: /a whole one/ });
  await sql.end();
  assert.equal(problems.mock.callCount(), 0);
  problems.mock.restore();
});
