// `drizzle(sql)`: Drizzle on a device. What drizzle-orm/postgres-js puts together, its own dialect and session, is put
// together here, since that module imports `postgres`, which no browser can load.
//
//   const db = drizzle(sql, { schema });
//   await sql.watch(live(db.select().from(todos)));   // live from kybersql/drizzle
import { createTableRelationsHelpers, type DrizzleConfig, extractTablesRelationalConfig } from "drizzle-orm";
import { PgDatabase, PgDialect } from "drizzle-orm/pg-core";
import type { PostgresJsDatabase } from "drizzle-orm/postgres-js";
import { PostgresJsSession } from "drizzle-orm/postgres-js/session";
import { npmVersion } from "drizzle-orm/version";
import type { PgliteSql } from "./index.ts";
import type { Raw } from "./sql.ts";

/** What Drizzle's columns read from Postgres's text: dates, times and timestamps, their arrays, and numeric arrays. They write those as text, and JSON. */
const READ = [1082, 1083, 1114, 1115, 1182, 1184, 1185, 1231];
const raw: Raw = { read: READ, bind: [...READ, 114, 3802] };

/** What Drizzle's session calls of postgres.js. The types are read as Drizzle does for its own queries alone, where on a server Drizzle sets them on the client. */
const clientOf = (sql: any): object => ({
  unsafe: (text: string, parameters?: unknown[]) => sql.unsafe(text, parameters, { raw }),
  begin: (run: (tx: object) => unknown) => sql.begin((tx: unknown) => run(clientOf(tx))),
  savepoint: (run: (tx: object) => unknown) => sql.savepoint((tx: unknown) => run(clientOf(tx))),
});

/** Drizzle on this browser's Postgres: the `db` that drizzle-orm/postgres-js makes on a server, of the same type, so what takes one takes either. */
export function drizzle<S extends Record<string, unknown> = Record<string, never>>(sql: PgliteSql, config: DrizzleConfig<S> = {}): PostgresJsDatabase<S> & { $client: PgliteSql } {
  if (!npmVersion.startsWith("0.45.")) throw new TypeError(`kybersql/pglite/drizzle runs drizzle-orm 0.45: this is ${npmVersion}`);
  const { schema: fullSchema, casing, cache, logger } = config;
  const tables = fullSchema && extractTablesRelationalConfig(fullSchema, createTableRelationsHelpers);
  const schema = tables && { fullSchema, schema: tables.tables, tableNamesMap: tables.tableNamesMap };
  const dialect = new PgDialect(casing && { casing });
  const log = logger === true ? { logQuery: (query: string, params: unknown[]) => console.log("Query:", query, params) } : logger || undefined;
  const session = new PostgresJsSession(clientOf(sql) as never, dialect, schema as never, { logger: log, cache } as never);
  return Object.assign(new PgDatabase(dialect, session as never, schema as never), { $client: sql }) as never;
}
