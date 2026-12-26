// `dialect(sql)`: Kysely in a browser, by Kysely's own Postgres compiler.
//
//   const db = new Kysely<Database>({ dialect: dialect(sql) });
//   await sql.watch(live(liveQueries(db).selectFrom("todos").selectAll()));   // from kybersql/kysely
import { CompiledQuery, type DatabaseConnection, type Dialect, PostgresAdapter, PostgresIntrospector, PostgresQueryCompiler, type QueryResult } from "kysely";
import type { PgliteSql } from "./index.ts";
import { type Connection, connection, quote } from "./sql.ts";

/** The local database's one connection, as Kysely holds one: in a transaction from when it begins one until it ends it. */
class Held implements DatabaseConnection {
  readonly #on: Connection;
  #tx: string | undefined;
  constructor(on: Connection) {
    this.#on = on;
  }
  async begin(mode: string): Promise<void> {
    this.#tx = await this.#on.begin(mode);
  }
  async end(commit: boolean): Promise<void> {
    const tx = this.#tx!;
    this.#tx = undefined;
    await this.#on.end(tx, commit);
  }
  async executeQuery<R>({ sql, parameters }: CompiledQuery): Promise<QueryResult<R>> {
    const rows = await this.#on.query(sql, parameters, this.#tx);
    return { rows: rows as R[], ...(/^(INSERT|UPDATE|DELETE|MERGE)$/.test(rows.command) && { numAffectedRows: BigInt(rows.count) }) };
  }
  streamQuery(): never {
    throw new Error("The local database has a query's rows at once: execute() it");
  }
}

/** A dialect for `new Kysely()` that runs on the local Postgres. `sql` is the app's, so `db.destroy()` does not end it. */
export function dialect(sql: PgliteSql): Dialect {
  const on = (sql as unknown as { [connection]: Connection })[connection];
  const savepoint = (words: string) => async (held: Held, name: string) => void (await held.executeQuery(CompiledQuery.raw(`${words} ${quote(name)}`)));
  return {
    createDriver: () => ({
      async init() {},
      acquireConnection: async () => new Held(on),
      beginTransaction: (held: Held, { isolationLevel, accessMode }) => held.begin([isolationLevel && `isolation level ${isolationLevel}`, accessMode].filter(Boolean).join(" ")),
      commitTransaction: (held: Held) => held.end(true),
      rollbackTransaction: (held: Held) => held.end(false),
      savepoint: savepoint("savepoint"),
      rollbackToSavepoint: savepoint("rollback to"),
      releaseSavepoint: savepoint("release"),
      async releaseConnection() {},
      async destroy() {},
    }),
    createQueryCompiler: () => new PostgresQueryCompiler(),
    createAdapter: () => new PostgresAdapter(),
    createIntrospector: (db) => new PostgresIntrospector(db),
  };
}
