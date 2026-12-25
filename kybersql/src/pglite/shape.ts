// The served tables as a device is to make them, read from the server's catalog as the user.
import { createHash } from "node:crypto";
import type { PendingQuery, Sql } from "../compat.ts";
import type { ColumnShape, Shape, TableShape } from "./wire.ts";

/** Which tables a device holds: by name, or by name with the query that reads each one's rows. */
export type Synced = readonly string[] | Record<string, PendingQuery<any>>;

/** A served table on the server: its shape, and what only the server needs of it. */
export interface ServedTable extends TableShape {
  readonly sql: string;
  readonly types: ReadonlyMap<string, string>;
  /** The sequence behind each column that has one. */
  readonly sequences: ReadonlyMap<string, string>;
  readonly from: { text: string; params: readonly unknown[] };
}

export interface Served {
  readonly tables: ServedTable[];
  shape(): Promise<Shape>;
}

export const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

interface Row {
  oid: string;
  schema: string;
  name: string;
  kind: string;
  rls: boolean;
  role: string;
  key: string[] | null;
  columns: Column[];
  also: { kind: "c" | "u" | "x" | "f" | "i"; sql: string; columns: string[]; target: string | null }[] | null;
  search_path: string;
  time_zone: string;
  styles: boolean;
}

interface Column {
  name: string;
  type: string;
  sorted: boolean;
  not_null: boolean;
  readable: boolean;
  insertable: boolean;
  generated: boolean;
  expression: string | null;
  /** The volatility of the database's own functions in the expression, the least stable. */
  calls: string | null;
  sequence: string | null;
  enum: { schema: string; name: string; labels: string[] } | null;
  extension: { name: string; schema: string } | null;
  builtin: boolean;
}

const CATALOG = `
select json_build_object(
  'oid', c.oid::text, 'schema', n.nspname, 'name', c.relname, 'kind', c.relkind, 'rls', row_security_active(c.oid), 'role', current_user,
  'search_path', current_setting('search_path'), 'time_zone', current_setting('TimeZone'),
  'styles', current_setting('DateStyle') like 'ISO%' and current_setting('IntervalStyle') = 'postgres',
  'key', (select json_agg(a.attname order by k.at) from pg_index i, unnest(i.indkey::int2[]) with ordinality k(num, at) join pg_attribute a on a.attrelid = c.oid and a.attnum = k.num
    where i.indrelid = c.oid and i.indisprimary and k.at <= i.indnkeyatts),
  'columns', (select json_agg(json_build_object(
      'name', a.attname, 'type', format_type(b.type, b.mod), 'not_null', a.attnotnull,
      -- 100 is the database's own collation, which is asked for a pair that bytes put the other way round.
      'sorted', case a.attcollation when 0 then false when 100 then 'a' < 'B'
        else (select co.collprovider = 'i' or (co.collprovider = 'c' and co.collcollate !~ '^(C|POSIX)') from pg_collation co where co.oid = a.attcollation) end,
      'readable', has_column_privilege(c.oid, a.attnum, 'select'), 'insertable', has_column_privilege(c.oid, a.attnum, 'insert'),
      'generated', a.attgenerated <> '', 'expression', pg_get_expr(d.adbin, d.adrelid),
      'calls', (select max(p.provolatile) from pg_depend x join pg_proc p on p.oid = x.refobjid
        where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_proc'::regclass),
      'sequence', coalesce(
        (select format('%I.%I', sn.nspname, s.relname) from pg_depend x join pg_class s on s.oid = x.objid join pg_namespace sn on sn.oid = s.relnamespace
          where a.attidentity <> '' and x.classid = 'pg_class'::regclass and x.refclassid = 'pg_class'::regclass and x.refobjid = c.oid and x.refobjsubid = a.attnum and x.deptype = 'i' and s.relkind = 'S'),
        (select format('%I.%I', sn.nspname, s.relname) from pg_depend x join pg_class s on s.oid = x.refobjid join pg_namespace sn on sn.oid = s.relnamespace
          where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_class'::regclass and s.relkind = 'S'
            and pg_get_expr(d.adbin, d.adrelid) ~ '^nextval\\(''[^'']+''::regclass\\)$')),
      'enum', case when e.typtype = 'e' then json_build_object('schema', en.nspname, 'name', e.typname,
        'labels', (select json_agg(enumlabel order by enumsortorder) from pg_enum where enumtypid = e.oid)) end,
      'extension', (select json_build_object('name', ext.extname, 'schema', xn.nspname) from pg_depend x join pg_extension ext on ext.oid = x.refobjid join pg_namespace xn on xn.oid = ext.extnamespace
        where x.classid = 'pg_type'::regclass and x.objid = e.oid and x.refclassid = 'pg_extension'::regclass and x.deptype = 'e'),
      'builtin', e.oid::int8 < 16384) order by a.attnum)
    from pg_attribute a
      left join pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum
      cross join lateral (
        with recursive beneath(type, mod) as (
          select a.atttypid, a.atttypmod
          union all select t.typbasetype, t.typtypmod from beneath join pg_type t on t.oid = beneath.type where t.typtype = 'd')
        select beneath.type, beneath.mod from beneath join pg_type t on t.oid = beneath.type where t.typtype <> 'd') b
      join pg_type bt on bt.oid = b.type
      join pg_type e on e.oid = case when bt.typcategory = 'A' and bt.typelem <> 0 then bt.typelem else bt.oid end
      join pg_namespace en on en.oid = e.typnamespace
    where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped),
  'also', (select json_agg(x) from (
      select k.contype::text as kind, format('alter table %I.%I add constraint %I %s', n.nspname, c.relname, k.conname, pg_get_constraintdef(k.oid)) as sql,
        array(select attname from pg_attribute where attrelid = c.oid and attnum = any(k.conkey)) as columns, nullif(k.confrelid, 0)::text as target
      from pg_constraint k where k.conrelid = c.oid and k.contype in ('c', 'u', 'x', 'f') and k.conparentid = 0
      union all
      select 'i', pg_get_indexdef(i.indexrelid), array(select attname from pg_attribute where attrelid = c.oid and attnum = any(i.indkey::int2[])), null
      from pg_index i join pg_class ic on ic.oid = i.indexrelid join pg_am am on am.oid = ic.relam
      where i.indrelid = c.oid and i.indisvalid and not i.indisprimary and am.amname in ('btree', 'hash', 'gin', 'gist', 'brin')
        and not exists (select from pg_constraint k where k.conindid = i.indexrelid and k.conrelid = c.oid) order by 1, 2) x)
)::text as shape
from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = to_regclass($1)`;

/** What reads the session, which on a device is nobody's. */
const SESSION = /\b(current_setting|current_user|session_user|current_role|user|current_catalog|current_database|current_schema|inet_client_addr|pg_backend_pid|txid_current|pg_current_xact_id)\b/i;

function refuse(code: string, message: string): Error {
  return Object.assign(new Error(`syncTables(): ${message}`), { code });
}

/** Reads the served tables as the user, and refuses what a device could not hold or this user's policies do not cover. */
export async function served(user: Sql, tables: Synced): Promise<Served> {
  const asked: [string, PendingQuery<any> | undefined][] = Array.isArray(tables) ? tables.map((t) => [t, undefined]) : Object.entries(tables as Record<string, PendingQuery<any>>);
  if (!asked.length) throw new TypeError("syncTables() takes the tables a device holds: [\"todos\"], or { todos: sql`select …` }");
  const rows = await Promise.all(
    asked.map(async ([name, query]) => {
      const [[found] = [], picked] = await Promise.all([user.unsafe(CATALOG, [name]).values() as unknown as Promise<string[][]>, query && user.unsafe(query.text, query.parameters as never[]).describe()]);
      if (!found) throw refuse("42P01", `there is no table ${name}, or its schema is not on this user's search_path`);
      const row = JSON.parse(found[0]!) as Row;
      return { row, name, query, picked: picked?.columns.map((c) => c.name as string) };
    }),
  );

  const oids = new Set(rows.map((r) => r.row.oid));
  const extensions = new Map<string, { name: string; schema: string }>();
  const enums = new Map<string, { schema: string; name: string; labels: string[] }>();
  const also: Row["also"] = [];
  const evaluate: { column: ColumnShape; expression: string }[] = [];

  const out = rows.map(({ row, name, query, picked }): ServedTable => {
    if (row.kind !== "r" && row.kind !== "p") throw refuse("42809", `${name} is not a table: serve the tables beneath it`);
    if (!row.rls)
      throw refuse(
        "42501",
        `no row-level security applies to ${name} for ${row.role}, so every row and every write would be allowed. Serve it through sql.as({ role, settings }) with policies on the table; a table everyone may read says so with "create policy … using (true)"`,
      );
    if (!row.styles) throw refuse("22023", "a device reads dates as Postgres's ISO DateStyle and the postgres IntervalStyle write them: set both on the database or the role");
    if (!row.key) throw refuse("42P16", `${name} has no primary key, by which a device and the server name a row`);
    const columns = picked ? picked.map((n) => row.columns.find((c) => c.name === n) ?? n) : row.columns.filter((c) => c.readable);
    for (const c of columns) if (typeof c === "string") throw refuse("42703", `the query for ${name} returns ${c}, which is no column of it: a device holds a table's rows as they are, and works out the rest itself`);
    const known = columns as Column[];
    for (const k of row.key) if (!known.some((c) => c.name === k)) throw refuse("42P16", `${name}'s primary key ${k} is ${picked ? "not among what its query returns" : `not readable by ${row.role}`}`);

    const sequences = new Map<string, string>();
    const shaped = known.map((c): ColumnShape => {
      if (c.extension) extensions.set(c.extension.name, c.extension);
      else if (c.enum) enums.set(`${c.enum.schema}.${c.enum.name}`, c.enum);
      else if (!c.builtin) throw refuse("0A000", `${name}.${c.name} is of type ${c.type}, a type of this database's own that a device cannot make. Name the columns to serve: { ${name}: sql\`select … from ${name}\` }`);
      const column: ColumnShape = { name: c.name, type: c.type, ...(c.sorted && { sorted: true }), notNull: c.not_null };
      const foreign = c.calls !== null || (c.expression !== null && SESSION.test(c.expression));
      if (c.generated) column.generated = foreign ? null : c.expression;
      else if (!c.insertable) column.later = true;
      else if (c.sequence) {
        column.ids = true;
        sequences.set(c.name, c.sequence);
      } else if (c.expression !== null) {
        if (!foreign) column.default = c.expression;
        else if (c.calls !== "v") evaluate.push({ column, expression: c.expression });
        else if (c.type === "uuid") column.default = "gen_random_uuid()";
        else column.later = true;
      }
      return column;
    });
    const names = new Set(known.map((c) => c.name));
    for (const a of row.also ?? []) if (a.columns.every((c) => names.has(c)) && (a.target === null || oids.has(a.target))) also.push(a);
    const sql = `${quote(row.schema)}.${quote(row.name)}`;
    return {
      id: `${row.schema}.${row.name}`,
      schema: row.schema,
      name: row.name,
      columns: shaped,
      key: row.key,
      sql,
      types: new Map(known.map((c) => [c.name, c.type])),
      sequences,
      from: query ? { text: `(${query.text})`, params: query.parameters } : { text: sql, params: [] },
    };
  });

  return {
    tables: out,
    async shape() {
      await Promise.all(
        evaluate.map(async ({ column, expression }) => {
          try {
            const [[value] = []] = (await user.unsafe(`select (${expression})::text`).values()) as unknown as (string | null)[][];
            if (value !== null && value !== undefined) column.default = `'${value.replaceAll("'", "''")}'::${column.type}`;
          } catch {
            column.later = true;
          }
        }),
      );
      const shape = {
        search_path: rows[0]!.row.search_path,
        time_zone: rows[0]!.row.time_zone,
        extensions: [...extensions.values()],
        enums: [...enums.values()],
        tables: out.map(({ id, schema, name, columns, key }): TableShape => ({ id, schema, name, columns, key })),
        // A foreign key needs the unique constraint it points to.
        also: [...also].sort((a, b) => Number(a.kind === "f") - Number(b.kind === "f")).map((a) => a.sql),
      };
      return { hash: createHash("sha256").update(JSON.stringify(shape)).digest("base64url"), ...shape };
    },
  };
}
