// The served tables as a device is to make them, read from the server's catalog as the user.
import { createHash } from "node:crypto";
import type { PendingQuery, Sql } from "../compat.ts";
import { carried, SESSION } from "./library.ts";
import type { ColumnShape, Shape, TableShape } from "./wire.ts";

/** What a table is synced with. */
export interface SyncedTable {
  /**
   * Whose rows they are, as a condition: ``{ where: sql`owner = ${userId}` }``. It works as a policy's `using` does. A device
   * is sent the rows it holds for, may change only those, and may not leave one that it does not hold for. A table with
   * row-level security needs none, and one it is given holds beside the policies.
   */
  where?: PendingQuery<any>;
}
/** Which tables a device holds: by name, or by name with whose rows they are, or with a query that reads the rows of each to send. */
export type Synced = readonly string[] | Record<string, SyncedTable | PendingQuery<any>>;
interface Text {
  text: string;
  params: readonly unknown[];
}

/** A served table on the server: its shape, and what only the server needs of it. */
export interface ServedTable extends TableShape {
  readonly sql: string;
  readonly types: ReadonlyMap<string, string>;
  /** The sequence behind each column that has one. */
  readonly sequences: ReadonlyMap<string, string>;
  readonly from: Text;
  /** What holds for the rows this user may write, besides the policies. */
  readonly where: Text | undefined;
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
  /** Its policies hold for this user. */
  rls: boolean;
  /** It has row-level security, for this user or not. */
  policies: boolean;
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
  /** Those functions. */
  callees: string[];
  domain: string | null;
  sequence: string | null;
  enum: { schema: string; name: string; labels: string[] } | null;
  extension: { name: string; schema: string } | null;
  builtin: boolean;
}

const CATALOG = `
select json_build_object(
  'oid', c.oid::text, 'schema', n.nspname, 'name', c.relname, 'kind', c.relkind, 'rls', row_security_active(c.oid), 'policies', c.relrowsecurity, 'role', current_user,
  'search_path', current_setting('search_path'), 'time_zone', current_setting('TimeZone'),
  'styles', current_setting('DateStyle') like 'ISO%' and current_setting('IntervalStyle') = 'postgres',
  -- The primary key, or else a unique index of columns that are never null, which names a row as well.
  'key', (select json_agg(a.attname order by k.at) from (
      select i.* from pg_index i where i.indrelid = c.oid and i.indisvalid and (i.indisprimary or (i.indisunique and i.indimmediate and i.indpred is null and i.indexprs is null
        and not exists (select from unnest(i.indkey::int2[]) with ordinality u(num, at) join pg_attribute a on a.attrelid = c.oid and a.attnum = u.num where u.at <= i.indnkeyatts and not a.attnotnull)))
      order by not i.indisprimary, i.indnkeyatts, i.indexrelid::regclass::text limit 1) i,
    unnest(i.indkey::int2[]) with ordinality k(num, at) join pg_attribute a on a.attrelid = c.oid and a.attnum = k.num where k.at <= i.indnkeyatts),
  'columns', (select json_agg(json_build_object(
      'name', a.attname, 'type', format_type(b.type, b.mod), 'not_null', a.attnotnull,
      -- 100 is the database's own collation, which is asked for a pair that bytes put the other way round.
      'sorted', case a.attcollation when 0 then false when 100 then 'a' < 'B'
        else (select co.collprovider = 'i' or (co.collprovider = 'c' and co.collcollate !~ '^(C|POSIX)') from pg_collation co where co.oid = a.attcollation) end,
      'readable', has_column_privilege(c.oid, a.attnum, 'select'), 'insertable', has_column_privilege(c.oid, a.attnum, 'insert'),
      'generated', a.attgenerated <> '', 'expression', pg_get_expr(d.adbin, d.adrelid),
      'calls', (select max(p.provolatile) from pg_depend x join pg_proc p on p.oid = x.refobjid
        where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_proc'::regclass),
      'callees', (select coalesce(json_agg(x.refobjid::text), '[]') from pg_depend x join pg_proc p on p.oid = x.refobjid where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_proc'::regclass),
      'domain', (select format('%I.%I', dn.nspname, dt.typname) from pg_type dt join pg_namespace dn on dn.oid = dt.typnamespace where dt.oid = a.atttypid and dt.typtype = 'd'),
      'sequence', coalesce(
        (select format('%I.%I', sn.nspname, s.relname) from pg_depend x join pg_class s on s.oid = x.objid join pg_namespace sn on sn.oid = s.relnamespace
          where a.attidentity <> '' and x.classid = 'pg_class'::regclass and x.refclassid = 'pg_class'::regclass and x.refobjid = c.oid and x.refobjsubid = a.attnum and x.deptype = 'i' and s.relkind = 'S'),
        (select format('%I.%I', sn.nspname, s.relname) from pg_depend x join pg_class s on s.oid = x.refobjid join pg_namespace sn on sn.oid = s.relnamespace
          where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_class'::regclass and s.relkind = 'S'
            and pg_get_expr(d.adbin, d.adrelid) ~ '^nextval\\(''[^'']+''::regclass\\)$')),
      'enum', case when e.typtype = 'e' then json_build_object('schema', en.nspname, 'name', e.typname,
        'labels', (select coalesce(json_agg(enumlabel order by enumsortorder), '[]') from pg_enum where enumtypid = e.oid)) end,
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

const isQuery = (x: unknown): x is PendingQuery<any> => typeof (x as { then?: unknown } | null)?.then === "function";

/** The condition a table is given, and what is wrong with one that would not tell users apart. */
function conditionOf(name: string, { where, ...rest }: SyncedTable, { rls }: Row): Text | undefined {
  const [other] = Object.keys(rest);
  if (other !== undefined) throw new TypeError(`syncTables(): ${name} takes { where }, and not ${other}`);
  if (where === undefined) return undefined;
  if (!isQuery(where)) throw new TypeError(`syncTables(): ${name}'s where is a condition in SQL: { where: sql\`owner = \${userId}\` }`);
  const { text, parameters: params } = where;
  if (params.includes(undefined as never)) throw new TypeError(`syncTables(): a value in ${name}'s where is undefined`);
  if (!rls && !params.length && !SESSION.test(text))
    throw new TypeError(`syncTables(): ${name}'s where names no user, so everyone could change those rows. For rows that everyone reads and nobody changes, turn on row-level security with "create policy … for select using (true)"`);
  return { text: `(${text}\n)`, params };
}

/** A query's text with its parameters numbered after `by` others: a `$1` in a string, a name or a comment is none. */
export function renumbered(text: string, by: number): string {
  if (!by) return text;
  return text.replace(/\be'(?:[^'\\]|''|\\[^])*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|--.*|\/\*[^]*?\*\/|(\$(?:[a-z_]\w*)?\$)[^]*?\1|\$(\d+)/gi, (all, _tag, n) => (n === undefined ? all : `$${Number(n) + by}`));
}

/** The tables whose policies have been told of as passed over. */
const told = new Set<string>();
function passedOver(name: string, role: string): void {
  if (told.has(name)) return;
  told.add(name);
  process.emitWarning(`syncTables(): ${name} has row-level security, which ${role} goes past, so only its \`where\` holds. For its policies too, give a client they apply to: { client: sql.as({ role, settings }) }`, "KyberWarning");
}

function refuse(code: string, message: string): Error {
  return Object.assign(new Error(`syncTables(): ${message}`), { code });
}

/** Reads the served tables as the user, and refuses what a device could not hold or this user's policies do not cover. */
export async function served(user: Sql, tables: Synced): Promise<Served> {
  const asked: [string, SyncedTable | PendingQuery<any>][] = Array.isArray(tables) ? tables.map((t) => [t, {}]) : Object.entries((tables ?? {}) as Record<string, SyncedTable | PendingQuery<any>>);
  if (!asked.length) throw new TypeError("syncTables() takes the tables a device holds: [\"todos\"], or { todos: { where: sql`owner = ${userId}` } }");
  const rows = await Promise.all(
    asked.map(async ([name, of]) => {
      if (typeof of !== "object" && !isQuery(of)) throw new TypeError(`syncTables(): ${name} takes {} or { where: sql\`owner = \${userId}\` }`);
      const query = isQuery(of) ? of : undefined;
      const [[found] = [], picked] = await Promise.all([user.unsafe(CATALOG, [name]).values() as unknown as Promise<string[][]>, query && user.unsafe(query.text, query.parameters as never[]).describe()]);
      if (!found) throw refuse("42P01", `there is no table ${name}, or its schema is not on this user's search_path`);
      const row = JSON.parse(found[0]!) as Row;
      return { row, name, query, where: query ? undefined : conditionOf(name, of as SyncedTable, row), picked: picked?.columns.map((c) => c.name as string) };
    }),
  );

  const oids = new Set(rows.map((r) => r.row.oid));
  const extensions = new Map<string, { name: string; schema: string }>();
  const enums = new Map<string, { schema: string; name: string; labels: string[] }>();
  const also: Row["also"] = [];
  /** What a column's own expression comes to depends on which functions a device has. */
  const expressed: { column: ColumnShape; of: Column }[] = [];
  const hidden = new Set<string>();

  const out = rows.map(({ row, name, query, where, picked }): ServedTable => {
    if (row.kind !== "r" && row.kind !== "p") throw refuse("42809", `${name} is not a table: serve the tables beneath it`);
    if (!row.rls) {
      if (where) row.policies && passedOver(name, row.role);
      else if (row.policies) throw refuse("42501", `${name} has row-level security, which ${row.role} goes past. Give a client its policies apply to: { client: sql.as({ role, settings }) }`);
      else throw refuse("42501", `nothing says which rows of ${name} are this user's. Say so here, { ${name}: { where: sql\`owner = \${userId}\` } }, or turn on row-level security for it`);
    }
    if (!row.styles) throw refuse("22023", "a device reads dates as Postgres's ISO DateStyle and the postgres IntervalStyle write them: set both on the database or the role");
    if (!row.key) throw refuse("42P16", `nothing tells the rows of ${name} apart, so a change made offline could reach the wrong one. Give it a key: alter table ${name} add column id uuid primary key default gen_random_uuid()`);
    const columns = picked ? picked.map((n) => row.columns.find((c) => c.name === n) ?? n) : row.columns.filter((c) => c.readable);
    for (const c of columns) if (typeof c === "string") throw refuse("42703", `the query for ${name} returns ${c}, which is no column of it: a device holds a table's rows as they are, and works out the rest itself`);
    const known = columns as Column[];
    for (const k of row.key) if (!known.some((c) => c.name === k)) throw refuse("42P16", `${name}'s key ${k} is ${picked ? "not among what its query returns" : `not readable by ${row.role}`}`);

    for (const c of row.columns) if (!known.includes(c)) hidden.add(c.name);

    const sequences = new Map<string, string>();
    const shaped = known.map((c): ColumnShape => {
      if (c.extension) extensions.set(c.extension.name, c.extension);
      else if (c.enum) enums.set(`${c.enum.schema}.${c.enum.name}`, c.enum);
      else if (!c.builtin) throw refuse("0A000", `${name}.${c.name} is of type ${c.type}, a type of this database's own that a device cannot make. Leave it out of what ${row.role} may select, or serve the other columns: { ${name}: sql\`select … from ${name}\` }`);
      const column: ColumnShape = { name: c.name, type: c.type, ...(c.sorted && { sorted: true }), notNull: c.not_null };
      if (c.generated) column.generated = null;
      else if (!c.insertable) column.later = true;
      else if (c.sequence) {
        column.ids = true;
        sequences.set(c.name, c.sequence);
      }
      expressed.push({ column, of: c });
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
      from: query ? { text: `(${query.text}\n)`, params: query.parameters } : where ? { text: `(select ${known.map((c) => `t.${quote(c.name)}`).join(", ")} from ${sql} t where ${where.text})`, params: where.params } : { text: sql, params: [] },
      where,
    };
  });

  return {
    tables: out,
    async shape() {
      const library = await carried(user, [...oids], new Set(extensions.keys()), [...hidden]);
      for (const e of library.enums) enums.set(`${e.schema}.${e.name}`, e);
      await Promise.all(
        expressed.map(async ({ column, of: c }) => {
          if (c.domain && library.first.domains.has(c.domain)) (column.domain = c.domain), (column.own = true);
          if (c.expression === null || column.ids || column.later) return;
          const here = c.callees.every((f) => library.first.functions.has(f)) && !SESSION.test(c.expression);
          if (here && c.callees.length) column.own = true;
          if (c.generated) column.generated = here ? c.expression : null;
          else if (here) column.default = c.expression;
          else if (c.calls === "v") c.type === "uuid" ? (column.default = "gen_random_uuid()") : (column.later = true);
          else
            try {
              const [[value] = []] = (await user.unsafe(`select (${c.expression})::text`).values()) as unknown as (string | null)[][];
              if (value !== null && value !== undefined) column.default = `'${value.replaceAll("'", "''")}'::${c.type}`;
            } catch {
              column.later = true;
            }
        }),
      );
      // What only the server's trigger fills in, a device is not to be asked for.
      rows.forEach(({ row }, i) => {
        if (library.filled.has(row.oid)) for (const c of out[i]!.columns) if (c.notNull && c.default === undefined && !c.ids && c.generated === undefined && !row.key!.includes(c.name)) c.later = true;
      });
      const shape = {
        search_path: rows[0]!.row.search_path,
        time_zone: rows[0]!.row.time_zone,
        extensions: [...extensions.values()],
        enums: [...enums.values()],
        tables: out.map(({ id, schema, name, columns, key }): TableShape => ({ id, schema, name, columns, key })),
        before: library.before,
        after: library.after,
        triggers: library.triggers,
        // A foreign key needs the unique constraint it points to.
        also: [...also].sort((a, b) => Number(a.kind === "f") - Number(b.kind === "f")).map((a) => a.sql),
      };
      return { hash: createHash("sha256").update(JSON.stringify(shape)).digest("base64url"), ...shape };
    },
  };
}
