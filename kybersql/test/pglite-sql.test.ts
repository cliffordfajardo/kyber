// The browser's `sql` tag writes the statement postgres.js would, and reads each value as it does. No database.
import assert from "node:assert/strict";
import { test } from "node:test";
import pg from "postgres";
import { postgres } from "../src/index.ts";
import { beginsTransaction, endsTransaction, statementsIn } from "../src/client.ts";
import { Builder, build, controls, Identifier, isTemplate, Join, JOIN, Parameter, parseArray, reader, serialize, elementOf } from "../src/pglite/sql.ts";

const theirs: any = pg("postgres://nobody@127.0.0.1:1/none");
const query = (strings: readonly string[], args: unknown[]) => ({
  [isTemplate]: true as const, strings, args, tagged: true,
  join(items: unknown[]): unknown { return query(JOIN, [new Join(this, items.filter((x) => x !== false && x !== null && x !== undefined))]); },
});
const ours: any = Object.assign((first: any, ...rest: unknown[]) => (Array.isArray(first?.raw) ? query(first, rest) : typeof first === "string" && !rest.length ? new Identifier(first) : new Builder(first, rest)), {
  json: (x: unknown) => new Parameter(x, 3802),
});

test("a template comes to the statement postgres.js makes of it", () => {
  const row = { id: 1, title: "it's", list_id: null };
  const statements: ((sql: any) => any)[] = [
    (sql) => sql`select 1`,
    (sql) => sql`select * from t where a = ${1} and b = ${"x"}`,
    (sql) => sql`insert into t ${sql(row)}`,
    (sql) => sql`insert into "app"."t" ${sql(row, "id", "title")} returning ${sql("id")}`,
    (sql) => sql`insert into t ${sql([row, { ...row, id: 2 }])}`,
    (sql) => sql`insert into t (a, b) values ${sql([[1, 2], [3, 4]])}`,
    (sql) => sql`insert into t ${sql(["a", "b"])} select 1, 2`,
    (sql) => sql`insert into t ${sql(row)} on conflict (id) do update set ${sql(row, "title")}`,
    (sql) => sql`update t set ${sql(row, ["title", "list_id"])} where id = ${1}`,
    (sql) => sql`select ${sql(["a", "t.b"])} from ${sql("app.t")} where id in ${sql([1, 2, 3])}`,
    (sql) => sql`select * from t where id in ${sql([])}`,
    (sql) => sql`select * from t where (a, b) in (${sql([[1, 2]])})`,
    (sql) => sql`select * from t ${true ? sql`where a = ${1}` : sql``} order by ${sql("we\"ird")} limit ${5}`,
    (sql) => sql`select * from t where ${sql` and `.join([sql`a = ${1}`, false, sql`b = ${2}`])}`,
    (sql) => sql`select * from f(${sql({ a: 1, b: 2 })})`,
    (sql) => sql`select x -- in\n, ${sql("y")} from t`,
    (sql) => sql`with u as (select ${1}) insert into t ${sql(row)}`,
    (sql) => sql`select ${sql.json({ a: 1 })}, ${true}, ${new Date(0)}, ${[1, 2]}, ${["a"]}, ${10n}`,
  ];
  for (const make of statements) {
    const [a, b] = [build(make(ours)), make(theirs).build()];
    assert.equal(a.text, b.text);
    assert.deepEqual(a.params.map((p) => p.oid), b.oids, a.text);
  }
  assert.throws(() => build(ours`select ${undefined}`), { code: "UNDEFINED_VALUE" });
  assert.throws(() => build(ours`update t set ${ours({})}`), { code: "NO_COLUMNS" });
});

test("values are read and written as postgres.js does", { skip: !process.env.KYBER_TEST_PG && "KYBER_TEST_PG names no test database" }, async () => {
  const sql = postgres(process.env.KYBER_TEST_PG!);
  const cases: [string, string][] = [
    ["true", "bool"], ["12", "int4"], ["9007199254740993", "int8"], ["1.10", "numeric"], ["1.5", "float8"], ["NaN", "float8"], ['{"a": [1, null]}', "jsonb"], ['"x"', "json"],
    ["2026-02-03", "date"], ["0044-03-15 BC", "date"], ["infinity", "timestamptz"], ["2026-02-03 04:05:06.789123+05:30", "timestamptz"], ["2026-07-03 04:05:06.7", "timestamp"], ["0001-01-01 00:00:00", "timestamp"],
    ['{1,NULL,3}', "int4[]"], ['{"a b","c\\"d\\\\",NULL,"NULL",""}', "text[]"], ["{{1,2},{3,4}}", "int8[]"], ['{t,f}', "bool[]"], ["{2026-01-01}", "date[]"], ["(1,2),(0,0)", "box"], ["abc", "varchar"], ["\\x00ff", "bytea"], ["1 day 02:00:00", "interval"],
  ];
  try {
    for (const [text, type] of cases) {
      const [row] = await sql.unsafe(`select v, format('%s', v) as t, '${type}'::regtype::oid::int as oid from (select $1::text::${type} as v) x`, [text]);
      let expected = row!.v;
      if (Buffer.isBuffer(expected)) expected = new Uint8Array(expected);
      assert.deepEqual(reader(row!.oid, elementOf(row!.oid))(row!.t), expected, `${type} ${text}`);
      if (type === "json" || type === "jsonb") continue;
      if (text.endsWith("BC")) continue;
      const [back] = await sql.unsafe(`select format('%s', $1::text::${type}) as t`, [serialize(expected, row!.oid, elementOf)]);
      // A Date holds milliseconds.
      if (!text.includes("789123")) assert.equal(back!.t, row!.t, `${type} ${text} written back`);
    }
  } finally {
    await sql.end();
  }
  assert.deepEqual(parseArray("[0:1]={a,b}", (x) => x), ["a", "b"]);
});

test("a statement that begins or ends a transaction is known for one, as kybersql knows it", () => {
  const texts = [
    "begin", "BEGIN read only", " \n start  transaction", "start", "commit", "Commit;", "end", "end work", "abort", "rollback", "rollback work", "rollback to a", "ROLLBACK  WORK to savepoint a", "rollback transaction to a", "rollback token",
    "savepoint a", "release a", "prepare transaction 'x'", "prepare x as select 1", "commit prepared 'x'", "select 1; commit", ";;commit", "-- commit\nselect 1", "-- x\ncommit", "/* commit; */ select 1", "/* x */ commit", "rollback /* x */ to a", "select '; commit; '", "select 'it''s; commit'",
    "select e'\\'; commit; '", "select 'a\\'; commit", 'select 1 as "; commit"', "do $$ begin perform 1; commit; end $$", "do $a$ begin perform $$; commit$$; end $a$; commit", "select case when true then 1 end", "select 1 as end", "endless", "select $1; end", "table$1; commit", "", "beginning",
  ];
  for (const text of texts) {
    const all = statementsIn(text);
    assert.equal(controls(text, true), all.some(endsTransaction), text);
    assert.equal(controls(text, false), all.some((s) => beginsTransaction(s) || endsTransaction(s)), text);
  }
});
