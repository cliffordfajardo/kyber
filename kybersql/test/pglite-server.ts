// A server of a test's own for `syncTables()`: its database, its route, and a network that can be taken away.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { postgres, type Sql } from "../src/index.ts";
import type { PgliteOptions, PgliteSql as DeviceSql, Sql as EitherSql } from "../src/pglite/index.ts";
export type { EitherSql };
import { postgres as device } from "../src/pglite/index.ts";
import { syncTables, type SyncTablesOptions } from "../src/pglite/server.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";
import { Postgres } from "./reference/index.ts";

export const SCHEMA = `
create extension kyber;
do $$ begin create role kyber_test_pglite_user; exception when duplicate_object or unique_violation then null; end $$;
create function me() returns text stable language sql as $$ select current_setting('app.user_id', true) $$;
create type priority as enum ('low', 'high');
create table lists (id uuid primary key default gen_random_uuid(), owner text not null default me(), title text not null, shared bool not null default false);
create table todos (
  id uuid primary key default gen_random_uuid(), list_id uuid not null references lists on delete cascade, title text not null check (title <> ''), done bool not null default false,
  priority priority not null default 'low', tags text[] not null default '{}', due timestamptz, amount numeric(12, 2), big bigint, meta jsonb, slug text unique,
  shout text generated always as (upper(title)) stored, created_at timestamptz not null default now());
create table counters (id serial primary key, owner text not null default me(), n int not null default 0);
create table secrets (id int primary key, words text);
create table writes (at bigint generated always as identity, op text, title text);
create function audit() returns trigger security definer language plpgsql as $$ begin insert into writes (op, title) values (tg_op, coalesce(new.title, old.title)); return null; end $$;
create trigger audit after insert or update or delete on todos for each row execute function audit();
alter table lists enable row level security; alter table todos enable row level security; alter table counters enable row level security;
create policy readable on lists for select to kyber_test_pglite_user using (owner = me() or shared);
create policy mine on lists to kyber_test_pglite_user using (owner = me());
create policy theirs on todos to kyber_test_pglite_user using (exists (select from lists l where l.id = list_id)) with check (exists (select from lists l where l.id = list_id));
create policy mine on counters to kyber_test_pglite_user using (owner = me());
grant select, insert, update, delete on lists, todos, counters to kyber_test_pglite_user;
grant usage on all sequences in schema public to kyber_test_pglite_user;
grant kyber_test_pglite_user to current_user;`;

export interface Net {
  /** `down`: no connection is answered. `deaf`: a POST is done, and its answer lost on the way. */
  state: "up" | "down" | "deaf";
  /** The users whose open streams have gone quiet without closing, as a network may leave them. A new one works. */
  mute(user: string): void;
  /** Every POST that arrived. */
  posts: number;
  /** The users who have no network of their own, whatever the others have. */
  readonly away: Set<string>;
}

export class World {
  readonly sql: Sql;
  readonly #base: string;
  /** Which test this is. Each has a route of its own, so that what the last one's devices left on the way finds nobody here. */
  #test = 0;
  readonly net: Net;
  tables: any = ["lists", "todos", "counters"];
  /** The tables are given as they stand. Without it, one that says nothing of writing is a user's to write, all of it: what most tests are not about. */
  exact = false;
  options: Partial<SyncTablesOptions> = {};
  /** The tables of a route that says whose rows are whose, made for each request. */
  route: ((user: string) => unknown) | undefined;
  /** The route is given the server's own client, and no role. */
  plain = false;
  readonly #admin: Postgres;
  readonly #name: string;
  readonly #server: Server;
  readonly #sockets: Map<Socket, string>;
  readonly #devices: DeviceSql[] = [];
  /** The writes being answered. */
  readonly #answering: Set<Promise<unknown>>;

  private constructor(admin: Postgres, name: string, sql: Sql, server: Server, net: Net, sockets: Map<Socket, string>, answering: Set<Promise<unknown>>) {
    this.#sockets = sockets;
    this.#answering = answering;
    this.#admin = admin;
    this.#name = name;
    this.sql = sql;
    this.#server = server;
    this.net = net;
    this.#base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/sync`;
  }

  get url(): string {
    return `${this.#base}/${this.#test}`;
  }

  /** `made` is what `create database` takes after the name, and `zone` the database's TimeZone. */
  static async make(url: string, name: string, { more = "", made = "", zone = "" } = {}): Promise<World> {
    const admin = new Postgres(url, { max: 2 });
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} ${made}`);
    if (zone) await admin.query(`alter database ${name} set timezone to '${zone}'`);
    const sql = postgres(url.replace(/\/[^/]*$/, `/${name}`), { onnotice() {} });
    await sql.unsafe(SCHEMA + more).simple();
    const streams = new Map<ServerResponse, string>();
    const net: Net = {
      state: "up",
      posts: 0,
      away: new Set(),
      mute(user) {
        for (const [res, of] of streams) if (of === user) (res.write = () => true), streams.delete(res);
      },
    };
    let world: World;
    const sockets = new Map<Socket, string>();
    const answering = new Set<Promise<unknown>>();
    const server = createServer((req, res) => {
      const user = String(req.headers.authorization ?? "");
      if (!world.url.endsWith(req.url!) || net.state === "down" || net.away.has(user)) return void req.socket.destroy();
      sockets.set(req.socket, user);
      // One request a socket, so that cutting one user off cuts nobody else's.
      res.shouldKeepAlive = false;
      if (req.method === "POST" && ++net.posts && net.state === "deaf") {
        res.end = () => (req.socket.destroy(), res);
      }
      if (!user) return void res.writeHead(401).end();
      if (req.method === "GET") streams.set(res, user), void res.on("close", () => streams.delete(res));
      const answered = world.given(world.route?.(user) ?? world.tables).then((tables) => syncTables(res, { client: world.plain ? world.sql : world.as(user), user, tables: tables as never, onError() {}, ...world.options }));
      if (req.method === "POST") answering.add(answered), void answered.finally(() => answering.delete(answered));
    });
    await new Promise<void>((up) => server.listen(0, "127.0.0.1", up));
    return (world = new World(admin, name, sql, server, net, sockets, answering));
  }

  /** The tables as the route gives them. */
  async given(tables: any): Promise<unknown> {
    if (this.exact) return tables;
    const all = Array.isArray(tables) ? tables.map((t) => [t, {}] as const) : Object.entries<any>(tables);
    return Object.fromEntries(
      await Promise.all(
        all.map(async ([name, of]) => {
          const [t] = await this.sql.unsafe("select relkind = 'v' as view, array(select attname::text from pg_attribute where attrelid = c.oid and attnum > 0 and not attisdropped and attgenerated = '' and ($2 or has_column_privilege('kyber_test_pglite_user', attrelid, attnum, 'select'))) as columns from pg_class c where oid = to_regclass($1)", [name, this.plain]);
          return [name, !t || t.view || of.writable || of.public ? of : { ...of, writable: t.columns.filter((c: string) => !of.columns || of.columns.includes(c)), deletable: true }];
        }),
      ),
    );
  }

  as(user: string): Sql {
    return this.sql.as({ role: "kyber_test_pglite_user", settings: { "app.user_id": user } });
  }

  device(user: string, options: PgliteOptions = {}): DeviceSql {
    const sql = device(this.url, { pglite: { user, headers: { authorization: user }, ...options } });
    this.#devices.push(sql);
    return sql;
  }

  /** Takes the network from one user, or from everybody, their open connections with it. */
  offline(user?: string): void {
    if (user === undefined) this.net.state = "down";
    else this.net.away.add(user);
    for (const [socket, of] of this.#sockets) if (user === undefined || of === user) socket.destroy(), this.#sockets.delete(socket);
  }

  online(user?: string): void {
    if (user === undefined) this.net.state = "up";
    else this.net.away.delete(user);
  }

  /** Ends every device, and waits for what is being answered, so that none of it arrives in the next test's empty tables. */
  async leave(): Promise<void> {
    await Promise.all(this.#devices.splice(0).map((d) => d.end()));
    this.#test++;
    await Promise.allSettled(this.#answering);
  }

  async end(): Promise<void> {
    await this.leave();
    this.#server.closeAllConnections();
    this.#server.close();
    await this.sql.end();
    await dropWithWorker(this.#admin, this.#name);
    await this.#admin.end();
  }
}

export const url = process.env.KYBER_TEST_PG;

/** A file's own world, and its tests: each starts on a network that works and an empty database, whatever the last one left. */
export async function worldOf(name: string): Promise<{ world(): World; live(name: string, run: (w: World) => Promise<void>): void; dir(): string }> {
  const skip = await liveSkip(url);
  let w: World;
  const dirs: string[] = [];
  before(async () => {
    if (!skip) w = await World.make(url!, name);
  });
  after(async () => {
    await w?.end();
    for (const d of dirs) rmSync(d, { recursive: true, force: true });
  });
  return {
    world: () => w,
    dir: () => (dirs.push(mkdtempSync(join(tmpdir(), "kybersql-pglite-"))), join(dirs.at(-1)!, "db")),
    live: (name, run) =>
      void test(name, { skip }, async () => {
        w.net.state = "up";
        w.net.away.clear();
        w.tables = ["lists", "todos", "counters"];
        w.options = {};
        w.route = undefined;
        w.plain = false;
        w.exact = false;
        await w.sql`truncate lists, todos, counters, writes`;
        try {
          await run(w);
        } finally {
          await w.leave();
        }
      }),
  };
}

export async function until(what: string, is: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 400; i++) {
    if (await is()) return;
    await sleep(25);
  }
  assert.fail(`never: ${what}`);
}
export const titles = async (sql: EitherSql): Promise<string[]> => (await sql<{ title: string }[]>`select title from todos order by title`).map((t) => t.title);
export const list = async (sql: EitherSql, shared = true): Promise<string> => (await sql<{ id: string }[]>`insert into lists ${sql({ title: "home", shared })} returning id`)[0]!.id;
