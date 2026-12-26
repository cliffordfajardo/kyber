// A table with a column of every kind, for what an ORM does with it on a device to be held to what it does on a server.
import * as c from "drizzle-orm/pg-core";
import { postgres } from "../src/index.ts";
import { url, type World } from "./pglite-server.ts";

export const kinds = c.pgTable("kinds", {
  id: c.integer().primaryKey(), stamp: c.timestamp(), zoned: c.timestamp({ mode: "string", withTimezone: true }), day: c.date(), dayDate: c.date("day_date", { mode: "date" }), time: c.time(), span: c.interval(),
  stamps: c.timestamp().array(), days: c.date().array(), doc: c.jsonb(), docs: c.json().array(), exact: c.numeric(), exacts: c.numeric().array(), big: c.bigint({ mode: "bigint" }), long: c.bigint({ mode: "number" }),
  float: c.doublePrecision(), words: c.text().array(), ok: c.boolean(), key: c.uuid(), point: c.point(),
});
const KINDS = `create table kinds (id int primary key, stamp timestamp, zoned timestamptz, day date, day_date date, time time, span interval, stamps timestamp[], days date[],
  doc jsonb, docs json[], exact numeric, exacts numeric[], big int8, long int8, float float8, words text[], ok bool, key uuid, point point)`;
export const ROWS: (typeof kinds.$inferInsert)[] = [
  {
    id: 1, stamp: new Date(1.7e12), zoned: "2026-03-04 05:06:07+00", day: "0044-03-15", dayDate: new Date("2024-02-29"), time: "01:02:03", span: "1 day 02:03:04", stamps: [new Date(0), new Date(1e12)], days: ["2024-01-01"],
    doc: { a: [1, "x", null], é: true }, docs: [{ x: 1 }, [2]], exact: "12345678901234567890.123", exacts: ["1.10", "2"], big: 2n ** 62n, long: Number.MAX_SAFE_INTEGER, float: 0.1, words: ["a,b", '"', "null", "", "\\"], ok: false,
    key: "6f2c1c1e-98b1-4e04-aba8-38f5b68f92e8", point: [1.5, -2],
  },
  { id: 2 }, { id: 3, doc: "text", words: [], docs: [] }, { id: 4, doc: 5 }, { id: 5, doc: [1, 2] }, { id: 6, doc: '{"a":1}' }, { id: 7, doc: false },
];

/** The table on a device and on a server, and a server's client of its own, since Drizzle sets how the one it is given reads dates. */
export async function kindsOf(w: World) {
  const ada = w.device("ada");
  await ada.sync();
  const [{ name }] = await w.sql<[{ name: string }]>`select current_database() as name`;
  const server = postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 2, onnotice() {} });
  await ada.unsafe(KINDS);
  await w.sql.unsafe(`drop table if exists kinds; ${KINDS}`);
  return { ada, server };
}

/** What an error says, whichever client it came from. */
export const caught = (e: any) => ({ name: e.name, message: e.message, code: e.code ?? e.cause?.code });
