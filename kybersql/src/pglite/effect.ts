// `layer(sql)`: Effect SQL in a browser, as the `SqlClient` an Effect asks for, and `watch()`, live queries on it.
//
//   const program = Effect.gen(function* () {
//     const db = yield* SqlClient.SqlClient;
//     yield* Stream.runForEach(watch(db`select * from todos`), (rows) => Effect.log(rows));
//   });
//   program.pipe(Effect.provide(layer(sql)));
//
// A row is the row @effect/sql-pg reads on a server, so what an Effect does with one is the same on both. Its values are read
// by src/effect-values.ts and its parameters written by effect-params.ts. A transaction is begun as Effect takes a connection
// for it, the one step Effect lets an interrupt end: the browser has one connection, and a wait for it may be a long one.
//
// @effect/sql-pglite is not used: it reads many types otherwise than @effect/sql-pg, and wants a PGlite in its own tab.
import { Effect, Layer, Option, Stream } from "effect";
import { Reactivity } from "effect/reactivity";
import { SqlClient, type SqlConnection, SqlError, Statement } from "effect/sql";
import { decoderFor } from "../effect-values.ts";
import { boundAs, isNamed } from "./effect-params.ts";
import type { RawResult } from "./engine.ts";
import type { PgliteSql } from "./index.ts";
import { type Built, type Connection, connection, controls } from "./sql.ts";

/** The options of @effect/sql-pg's `PgClient.layer()` that say how names are written. */
export interface LayerOptions {
  /** A result's column names, such as `snake_case` to `camelCase`. */
  readonly transformResultNames?: ((name: string) => string) | undefined;
  /** The names a statement is given, such as `camelCase` to `snake_case`. */
  readonly transformQueryNames?: ((name: string) => string) | undefined;
  /** Whether the names inside JSON values are transformed too. They are unless this is false. */
  readonly transformJson?: boolean | undefined;
}

/** Effect's `SqlClient` on this browser's Postgres. `sql` is the app's, so it outlives the layer. */
export const layer = (sql: PgliteSql, options: LayerOptions = {}): Layer.Layer<SqlClient.SqlClient> =>
  Layer.effect(SqlClient.SqlClient, clientOf((sql as unknown as { [connection]: Connection })[connection], options)).pipe(Layer.provide(Reactivity.layer));

/**
 * A statement's rows, then its rows again after every commit that changes them, from this tab, another or the server: what
 * `watch()` of kybersql/effect is on a server. It reads the `SqlClient` that `layer()` provides, and ends when the stream does.
 */
export function watch<A extends object>(statement: Statement.Statement<A>): Stream.Stream<ReadonlyArray<A>, SqlError.SqlError, SqlClient.SqlClient> {
  return Stream.unwrap(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const on = (sql as { [connection]?: Connection })[connection];
      if (!on) return yield* Effect.die(new TypeError(`kybersql/pglite/effect watches on the SqlClient of its layer(), and this one is ${JSON.stringify(sql.driver)}'s: on a server, watch() is kybersql/effect's`));
      if (!Effect.isEffect(statement)) return yield* Effect.die(new TypeError("watch() takes a statement of Effect's. Standard Queries do not run in a browser yet"));
      if (Option.isSome(yield* Effect.serviceOption(sql.transactionService)))
        return yield* Effect.die(new TypeError("A live query follows what transactions commit, so it is watched outside sql.withTransaction, where nothing waits for it to end"));
      const transformer = yield* Statement.CurrentTransformer;
      const given = statement as Statement.Statement<unknown>;
      const asked = transformer ? yield* Effect.withFiber((fiber) => Effect.useSpan("kybersql.watch", (span) => transformer(given, sql, fiber, span))) : given;
      const [text, params] = asked.compile();
      const { transformRows } = asked as { transformRows?: Transform };
      // Made first, so that a live query interrupted as it opens is closed too, once it has.
      const ending = yield* Effect.acquireRelease(Effect.sync(() => new AbortController()), (ending) => Effect.sync(() => ending.abort()));
      const live = yield* attempt("watch", () => on.watch(built(text, params), ending.signal, (raw) => objects(raw, transformRows)));
      const [first, batches] = [[...live.data], live.batches()[Symbol.asyncIterator]()];
      const changes = Stream.fromAsyncIterable({ [Symbol.asyncIterator]: () => batches }, failure("watch"));
      return Stream.concat(Stream.succeed(first), Stream.map(changes, (batch) => batch.value));
    }),
  );
}

type Transform = (<A extends object>(rows: ReadonlyArray<A>) => ReadonlyArray<A>) | undefined;

/** What Effect sends to end a transaction it undoes, told by the comment from a ROLLBACK in a statement, which the browser refuses. */
const ROLLBACK = `ROLLBACK -- ${Math.random()}`;

const clientOf = (on: Connection, { transformResultNames, transformQueryNames, transformJson }: LayerOptions) =>
  Effect.map(
    SqlClient.make({
      driver: "pglite",
      acquirer: Effect.sync(() => new Held(on)),
      transactionAcquirer: Effect.gen(function* () {
        const held = new Held(on);
        // Before it is begun, so that one begun after nobody waits for it is undone.
        yield* Effect.addFinalizer(() => Effect.sync(() => held.leave()));
        yield* held.begin(yield* SqlClient.BeginTransaction);
        return held;
      }),
      begin: () => Effect.void,
      commit: (held) => (held as Held).commit(),
      rollback: ROLLBACK,
      isTransaction: (held) => (held as Held).open,
      releaseSavepoint: (name) => `RELEASE SAVEPOINT ${name}`,
      compiler: compilerOf(transformQueryNames),
      spanAttributes: [["db.system.name", "postgresql"]],
      transformRows: transformResultNames && Statement.defaultTransforms(transformResultNames, transformJson).array,
    }),
    (client) => Object.assign(client, { [connection]: on, reserve: Effect.fail(failure("reserve")(new TypeError("A browser has one connection, which its tabs share, so none is reserved: use sql.withTransaction"))) }),
  );

/** @effect/sql-pg's own compiler, which cannot be imported without its sockets. */
function compilerOf(transform: ((name: string) => string) | undefined): Statement.Compiler {
  const escape = Statement.defaultEscape('"');
  return Statement.makeCompiler<never>({
    dialect: "pg",
    placeholder: (i) => `$${i}`,
    onIdentifier: transform ? (name, plain) => escape(plain ? name : transform(name)) : escape,
    onRecordUpdate: (placeholders, alias, columns, values, returning) => [
      `(values ${placeholders}) AS ${alias}${columns}${returning ? ` RETURNING ${returning[0]}` : ""}`,
      returning ? values.flat().concat(returning[1]) : values.flat(),
    ],
    onCustom: () => {
      throw new TypeError("This fragment is another client's");
    },
  });
}

/** The browser's connection as Effect holds one: for a statement, or for a transaction until it ends. */
class Held implements SqlConnection.Connection {
  readonly #on: Connection;
  /** The transaction, asked for and perhaps not begun yet. */
  #tx: Promise<string> | undefined;
  #over = false;
  /** Whether the tab that ran the database took it along. It is still to be ended, and a commit then says it is gone. */
  #lost = false;

  constructor(on: Connection) {
    this.#on = on;
  }

  get open(): boolean {
    return !this.#over && !this.#lost;
  }

  begin(statement = "begin") {
    this.#tx = this.#on.begin(statement.replace(/^\s*(begin(\s+(work|transaction))?|start\s+transaction)\b/i, ""));
    return attempt("begin", () => this.#tx!);
  }

  commit() {
    return attempt("commit", () => this.#end(true));
  }

  /** Undoes the transaction unless it has ended, once it is begun. One the browser no longer has is undone already. */
  leave(): Promise<void> {
    return this.#end(false).catch(() => {});
  }

  async #end(commit: boolean): Promise<void> {
    if (this.#over) return;
    this.#over = true;
    const tx = await this.#tx;
    if (tx !== undefined) await this.#on.end(tx, commit);
  }

  /** What was read and what it is made into are one attempt: a value that cannot be read fails the statement. */
  #run<A>(operation: string, sql: string, params: readonly unknown[], read: (raw: RawResult) => A) {
    return attempt(operation, async () => {
      const statement = built(sql, params);
      await this.#check(params);
      return read(await this.#send(statement));
    });
  }

  /** @effect/sql-pg refuses a value that is none of its named type's before it sends anything, so the transaction goes on. Here Postgres is asked. */
  async #check(params: readonly unknown[]): Promise<void> {
    if (!this.#tx) return;
    for (const { oid, text } of params.filter(isNamed).map(boundAs)) {
      if (text == null) continue;
      const [[valid, type]] = (await this.#send({ text: "select pg_input_is_valid($1, t), t from format_type($2::text::oid, null) t", params: [{ oid: 25, text }, { oid: 25, text: String(oid) }] })).rows as [[string, string]];
      if (valid !== "t") throw new TypeError(`${JSON.stringify(text)} is no value of type ${type}`);
    }
  }

  async #send(statement: Built): Promise<RawResult> {
    const tx = await this.#tx;
    try {
      return await this.#on.run(statement, tx);
    } catch (e) {
      if (isClosed(e)) this.#lost = true;
      throw e;
    }
  }

  execute(sql: string, params: readonly unknown[], transform: Transform) {
    return this.#run("execute", sql, params, (raw) => rowsOf(raw, transform));
  }
  executeUnprepared(sql: string, params: readonly unknown[], transform: Transform) {
    return sql === ROLLBACK ? Effect.as(Effect.promise(() => this.leave()), []) : this.#run("executeUnprepared", sql, params, (raw) => rowsOf(raw, transform));
  }
  executeValues(sql: string, params: readonly unknown[]) {
    return this.#run("executeValues", sql, params, (raw) => raw.rows.map(values(raw)));
  }
  executeValuesUnprepared(sql: string, params: readonly unknown[]) {
    return this.executeValues(sql, params);
  }
  executeRaw(sql: string, params: readonly unknown[]) {
    return this.#run("executeRaw", sql, params, (raw) => ({ command: raw.command, rowCount: raw.count, fields: raw.fields.map(([name, dataTypeId]) => ({ name, dataTypeId })), rows: rowsOf(raw) }));
  }
  /** The browser has a query's rows at once, so they are one chunk. */
  executeStream(sql: string, params: readonly unknown[], transform: Transform) {
    return Stream.fromArrayEffect(this.execute(sql, params, transform) as Effect.Effect<any[], SqlError.SqlError>);
  }
  /** All of them or none, as @effect/sql-pg sends them: in the transaction that is open, else in one of their own. */
  executeBatch(statements: ReadonlyArray<readonly [sql: string, params: readonly unknown[]]>) {
    return attempt("executeBatch", async (signal) => {
      // One that cannot be sent is found before any is, and they go together: what is caught or interrupted after that is Postgres's to undo.
      const all = statements.map(([sql, params]) => built(sql, params));
      if (all.some(({ text }) => controls(text, true))) throw new TypeError("A batch is one transaction, which no statement of it can end");
      const sent = async (on: Held) => (await Promise.all(all.map((statement) => on.#send(statement)))).map((raw) => rowsOf(raw));
      if (this.#tx) {
        await this.#check(statements.flatMap(([, params]) => params));
        return sent(this);
      }
      const own = new Held(this.#on);
      own.#tx = this.#on.begin("");
      try {
        // One nobody waits for any more is not sent, however long the browser took to be free.
        await own.#tx;
        signal.throwIfAborted();
        const results = await sent(own);
        signal.throwIfAborted();
        await own.#end(true);
        return results;
      } finally {
        await own.leave();
      }
    });
  }
}

const built = (text: string, params: readonly unknown[]): Built => ({ text, params: params.map(boundAs) });

/** A row's values, as Effect's codecs make them. */
function values({ fields }: RawResult): (row: RawResult["rows"][number]) => unknown[] {
  const decoders = fields.map(([name, type]) => {
    const decoder = decoderFor(type);
    if (typeof decoder === "function") return decoder;
    throw new TypeError(`The column ${JSON.stringify(name)} is of type ${decoder.refused}`);
  });
  return (row) => row.map((text, i) => (text === null ? null : decoders[i]!(text)));
}

/** A row as an object. A column named `__proto__` is a column like any other. */
function objects(raw: RawResult, transform?: Transform): (row: RawResult["rows"][number]) => object {
  const read = values(raw);
  const names = raw.fields.map(([name]) => name);
  const object = (row: RawResult["rows"][number]) => {
    const o = {};
    read(row).forEach((value, i) => Object.defineProperty(o, names[i]!, { value, enumerable: true, writable: true, configurable: true }));
    return o;
  };
  return transform ? (row) => transform([object(row)])[0]! : object;
}
const rowsOf = (raw: RawResult, transform?: Transform) => raw.rows.map(objects(raw, transform));

const codeOf = (e: unknown) => String((e as { code?: unknown } | null)?.code ?? "");
/** Whether the client or the tab that ran the database went, and its transactions with it. */
const isClosed = (e: unknown) => /^CONNECTION_/.test(codeOf(e));

const attempt = <A>(operation: string, run: (signal: AbortSignal) => Promise<A>) => Effect.tryPromise({ try: run, catch: failure(operation) });

/** An error as Effect's SqlError, by its SQLSTATE as @effect/sql-pg classifies one. */
const failure = (operation: string) => (cause: unknown) => {
  const props = { cause, message: cause instanceof Error ? cause.message : String(cause), operation };
  const constraint = (cause as { constraint_name?: string } | null)?.constraint_name?.trim() || "unknown";
  const code = codeOf(cause);
  const is = (...starts: string[]) => starts.some((start) => code.startsWith(start));
  const reason =
    is("08", "CONNECT") ? new SqlError.ConnectionError(props)
    : is("28") ? new SqlError.AuthenticationError(props)
    : is("42501") ? new SqlError.AuthorizationError(props)
    : is("42") ? new SqlError.SqlSyntaxError(props)
    : is("23505") ? new SqlError.UniqueViolation({ ...props, constraint })
    : is("23") ? new SqlError.ConstraintError(props)
    : is("40P01") ? new SqlError.DeadlockError(props)
    : is("40001") ? new SqlError.SerializationError(props)
    : is("55P03") ? new SqlError.LockTimeoutError(props)
    : is("57014") ? new SqlError.StatementTimeoutError(props)
    : new SqlError.UnknownError(props);
  return new SqlError.SqlError({ reason });
};
