// Checks that an ORM gives the same answers in the browser client as on a real server. Used by pglite-drizzle.test.ts and
// pglite-kysely.test.ts, which each do this:
//
//   1. columnTypesOf(w) makes the same empty table in two databases: PGlite and a real Postgres.
//   2. The test runs the same steps on both through its ORM: insert from ROWS, then read, update, delete and cause errors.
//   3. The real Postgres's results are the right answer, and PGlite's must equal them.
//
// Nothing here is Drizzle's or Kysely's, so that every ORM is given the same table and rows.
import { postgres } from "../src/index.ts";
import { url, type World } from "./pglite-server.ts";

const TABLE = `create table column_types (id int primary key, stamp timestamp, zoned timestamptz, day date, day_date date, time time, span interval, stamps timestamp[], days date[],
  doc jsonb, docs json[], exact numeric, exacts numeric[], big int8, long int8, float float8, words text[], ok bool, key uuid, point point)`;

/** Values that are easy to get wrong: numbers too big for JavaScript, a date in the year 44, empty arrays, JSON that is only a string. A column left out is NULL. */
export const ROWS = [
  {
    id: 1, stamp: new Date(1.7e12), zoned: "2026-03-04 05:06:07+00", day: "0044-03-15", dayDate: new Date("2024-02-29"), time: "01:02:03", span: "1 day 02:03:04", stamps: [new Date(0), new Date(1e12)], days: ["2024-01-01"],
    doc: { a: [1, "x", null], é: true }, docs: [{ x: 1 }, [2]], exact: "12345678901234567890.123", exacts: ["1.10", "2"], big: 2n ** 62n, long: Number.MAX_SAFE_INTEGER, float: 0.1, words: ["a,b", '"', "null", "", "\\"], ok: false,
    key: "6f2c1c1e-98b1-4e04-aba8-38f5b68f92e8", point: [1.5, -2] as [number, number],
  },
  { id: 2 }, { id: 3, doc: "text", words: [], docs: [] }, { id: 4, doc: 5 }, { id: 5, doc: [1, 2] }, { id: 6, doc: '{"a":1}' }, { id: 7, doc: false },
];

/**
 * Makes the table on both sides and returns a client for each: `pgliteClient` is from kybersql/pglite and runs on PGlite, and
 * `serverClient` is from kybersql and connects to the real Postgres. `serverClient` is a new one, since Drizzle changes how the
 * client it is given reads dates.
 */
export async function columnTypesOf(w: World) {
  const pgliteClient = w.device("ada");
  await pgliteClient.sync();
  const [{ name }] = await w.sql<[{ name: string }]>`select current_database() as name`;
  const serverClient = postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 2, onnotice() {} });
  await pgliteClient.unsafe(TABLE);
  await w.sql.unsafe(`drop table if exists column_types; ${TABLE}`);
  return { pgliteClient, serverClient };
}

/** The parts of an error that must be the same on both sides. Drizzle keeps Postgres's code on `cause`. */
/** A device's error goes on to say why what the server has may not be there. */
export const caught = (e: any) => ({ name: e.name, message: e.message.replace(/ in the local database: .*/, ""), code: e.code ?? e.cause?.code });
