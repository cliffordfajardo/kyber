// What the type check shows of `Sql` from `kybersql/pglite`, which kybersql's client is one of and the browser's
// is another: nothing here runs. The typecheck holds each line, and each expected error to the line below it.
import { pgTable, text, timestamp } from "drizzle-orm/pg-core";
import { drizzle as onServer, type PostgresJsDatabase } from "drizzle-orm/postgres-js";
import { Kysely } from "kysely";
import { live as liveDrizzle } from "../src/drizzle.ts";
import type { exact, Sql as ServerSql, TransactionSql as ServerTransaction } from "../src/index.ts";
import { live as liveKysely, liveQueries } from "../src/kysely.ts";
import { drizzle } from "../src/pglite/drizzle.ts";
import type { Fragment, PgliteSql, Sql, TransactionSql } from "../src/pglite/index.ts";
import { dialect } from "../src/pglite/kysely.ts";
import { useLive } from "../src/pglite/react.ts";

type Todo = { id: string; title: string; created_at: Date };
type IsAny<T> = 0 extends 1 & T ? true : false;
/** An import that did not resolve would be `any`, and every line below would hold. */
export const resolved: IsAny<ServerSql> | IsAny<Sql> | IsAny<PgliteSql> | IsAny<TransactionSql> = false;

declare const server: ServerSql;
declare const device: PgliteSql;
declare const serverTx: ServerTransaction;
declare const deviceTx: TransactionSql;
declare const todo: Todo;

// Functions of an app's, written once.
export const open = (sql: Sql, where: Fragment) => sql<Todo[]>`select * from todos where ${where}`;
export const add = (sql: Sql | TransactionSql, row: Todo) => sql<Todo[]>`insert into todos ${sql(row)} returning *`;
export const rename = (sql: Sql, row: Todo) => sql`update todos set ${sql(row, "title")}, ${sql(row, ["title"])} where id in ${sql([row.id])} and ${sql("id")} = ${row.id}`;
export const generic = <T extends { id: string }>(sql: Sql, rows: T[]) => sql`insert into todos ${sql(rows)} ${sql(rows, "id")}`;
export const undo = (sql: Sql) => sql.begin("read only", (tx) => tx.begin("read only", async (inner) => (await inner.rollback(), { saved: false })));
export const both = (sql: Sql, row: Todo) => sql.begin((tx) => tx.savepoint("one", (sp) => sp.begin((inner) => add(inner, row))));

// Each client is one, and so is an identity's, one with types of its own, and either's transaction.
open(server, server`done`), open(device, device`done`);
open(server.as({ role: "ada" }), server`true`);
declare const typed: ServerSql<{ [K in keyof typeof exact]: bigint }>;
open(typed, typed`true`);
add(server, todo), add(device, todo), add(serverTx, todo), add(deviceTx, todo);
rename(server, todo), rename(device, todo), generic(server, [todo]), generic(device, [todo]), both(server, todo), both(device, todo), undo(server), undo(device);

// Rows, their count and a live query's keep their types.
export async function rows(sql: Sql) {
  const found = await open(sql, sql`true`);
  found[0]!.created_at satisfies Date;
  found.count satisfies number;
  // @ts-expect-error: no such column
  found[0]!.nope;
  // @ts-expect-error: what only a connection to a server has
  found.statement;
  (await sql.begin((tx) => add(tx, todo))).count satisfies number;
  (await open(sql, sql`true`).values())[0]! satisfies unknown[];
  await using live = await open(sql, sql`true`).watch({ key: (t) => t.id, onAdded: (e) => e.row.title satisfies string });
  live.data[0]!.title satisfies string;
}
useLive(open(device, device`true`)).data?.[0]?.created_at satisfies Date | undefined;

// An ORM's database is one type on both, and its live queries give its rows.
const table = pgTable("todos", { id: text().primaryKey(), at: timestamp().notNull() });
const schema = { table };
export const addTodo = (db: PostgresJsDatabase<typeof schema>) => db.insert(table).values({ id: "1", at: new Date() });
const onDevice = drizzle(device, { schema });
addTodo(onDevice), addTodo(onServer(server, { schema }));
export async function orm(sql: Sql, kysely: Kysely<{ todos: Todo }>) {
  await using list = await sql.watch(liveDrizzle(onDevice.select().from(table)), { key: (t) => t.id, onAdded: (e) => e.row.at satisfies Date });
  list.data[0]!.at satisfies Date;
  await using one = await sql.watch(liveDrizzle(onDevice.query.table.findFirst()), { onChanged: (e) => e.value?.at satisfies Date | undefined });
  one.data?.at satisfies Date | undefined;
  await using rows = await sql.watch(liveKysely(liveQueries(kysely).selectFrom("todos").select("title")));
  rows.data[0]!.title satisfies string;
  // @ts-expect-error: not selected
  rows.data[0]!.id;
  // @ts-expect-error: one value has no rows to add
  await sql.watch(liveDrizzle(onDevice.query.table.findFirst()), { onAdded() {} });
}
orm(device, new Kysely({ dialect: dialect(device) })), orm(server, new Kysely({ dialect: dialect(device) }));
useLive(liveDrizzle(onDevice.query.table.findFirst()), device).data?.at satisfies Date | undefined;
useLive(todo.id && liveDrizzle(onDevice.select().from(table)), device).data?.[0]?.at satisfies Date | undefined;
// @ts-expect-error: it names no client
useLive(liveDrizzle(onDevice.select().from(table)));

export function refused(sql: Sql, tx: TransactionSql) {
  // @ts-expect-error: a column misspelled
  sql(todo, "titel");
  // @ts-expect-error: in a list too
  sql(todo, ["titel"]);
  // @ts-expect-error: undefined is not a value
  sql`select ${undefined}`;
  // @ts-expect-error: nor is a symbol
  sql.unsafe("select $1", [Symbol()]);
  // @ts-expect-error: a transaction's query is not live
  tx`select 1`.watch();
  // @ts-expect-error: a device's alone
  sql.sync();
  // @ts-expect-error: a server's alone
  sql.as({ role: "ada" });
  // @ts-expect-error: the browser's client is no server's
  device satisfies ServerSql;
}
