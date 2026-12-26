// The served tables as a device is to make them, read from the server's catalog as the user.
import { createHash } from "node:crypto";
import type { PendingQuery, Sql } from "../compat.ts";
import { carried, readsSession, refuse } from "./library.ts";
import type { ColumnShape, Shape, TableShape } from "./wire.ts";

/** What the browser is given of a table. Nothing of it can be written until the route says what. */
export interface SyncedTable {
  /**
   * Whose rows they are, as a condition: ``{ where: sql`owner = ${userId}` }``. It works as a policy's `using` does. A device
   * is sent the rows it holds for, may change only those, and may not leave one that it does not hold for. A table with
   * row-level security needs none. There, one says which of the user's rows to send, ``{ where: sql`not archived` }``,
   * and what they may write is the policies' to say.
   */
  where?: PendingQuery<any>;
  /** Everyone's to read, and nobody's to write: for a table that has no row-level security and needs none. */
  public?: true;
  /** The columns a device is sent, its key among them. Without it, every column the user may read. */
  columns?: readonly string[];
  /**
   * The columns a user may write, in the rows they may write. With them, a user may add rows too: a new row's key is
   * always theirs to give, and what its other columns hold is the server's to say, by its defaults and triggers.
   */
  writable?: readonly string[];
  /** Users may delete the rows they may write. */
  deletable?: boolean;
}
/** Which tables a device holds, and views on them: by name, to read, or by name with what each is given. */
export type Synced = readonly string[] | Record<string, SyncedTable>;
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
  /** What must hold for a row before a write and after it, where no policy says whose it is. */
  readonly guard: Text | undefined;
  readonly public: boolean;
  /** What a query of it calls the table: its own name, as a `where` may too. */
  readonly ref: string;
  /** Of its key, the columns that a default makes another value of each time: the user's to give a new row without being named. */
  readonly made: ReadonlySet<string>;
  /** The constraints that speak of a column this user is not sent. */
  readonly hidden: ReadonlySet<string>;
  /** This user may be given ids for rows to add. */
  readonly adds: boolean;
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
  /** `uses` is the columns it needs, "" for the row as a whole, `there` those it needs of its target, and `calls` the app's functions. */
  also: { name: string; kind: "c" | "u" | "x" | "f" | "i"; sql: string; uses: string[]; calls: string[]; target: string | null; there: string[] }[] | null;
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
  /** The volatility of the functions in the expression, the least stable. */
  calls: string | null;
  /** Those functions, the app's and the extensions'. */
  callees: string[];
  /** One of them is security definer, or names one that is. */
  definer: boolean;
  /** It is another value each time. */
  moves: boolean;
  /** The columns in it, "" for the row as a whole. */
  uses: string[];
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
      'callees', (select coalesce(json_agg(x.refobjid::text), '[]') from pg_depend x where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_proc'::regclass),
      -- With those its functions name in turn: what one says may be what another told it.
      'definer', exists (with recursive used(oid) as (
          select x.refobjid from pg_depend x where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_proc'::regclass
          union select q.oid from used join pg_proc p on p.oid = used.oid join pg_proc q on q.oid >= 16384 and (p.prosrc ~* ('\\m' || regexp_replace(q.proname, '(\\W)', '\\\\\\1', 'g') || '\\M')
            or exists (select from pg_depend y where y.classid = 'pg_proc'::regclass and y.objid = p.oid and y.refclassid = 'pg_proc'::regclass and y.refobjid = q.oid)))
        select from used join pg_proc p on p.oid = used.oid where p.prosecdef),
      -- By name, since Postgres records no use of its own functions.
      'moves', exists (select from regexp_matches(pg_get_expr(d.adbin, d.adrelid), '([a-z_][a-z0-9_]*)[(]', 'g') m join pg_proc p on p.proname = m[1] where p.provolatile = 'v'),
      'uses', (select coalesce(json_agg(coalesce(u.attname, '')), '[]') from pg_depend x left join pg_attribute u on u.attrelid = x.refobjid and u.attnum = x.refobjsubid and x.refobjsubid > 0 where x.classid = 'pg_attrdef'::regclass and x.objid = d.oid and x.refclassid = 'pg_class'::regclass and x.refobjid = c.oid),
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
  -- What each needs is from Postgres's own record of it. A constraint's index has some of a constraint's.
  'also', (select json_agg(json_build_object('name', x.name, 'kind', x.kind, 'sql', x.sql, 'target', x.target, 'there', x.there,
      'uses', (select coalesce(json_agg(distinct coalesce(a.attname, '')), '[]') from pg_depend d left join pg_attribute a on a.attrelid = d.refobjid and a.attnum = d.refobjsubid and d.refobjsubid > 0
        where ((d.classid = 'pg_constraint'::regclass and d.objid = x.con) or (d.classid = 'pg_class'::regclass and d.objid = x.ind)) and d.refclassid = 'pg_class'::regclass and d.refobjid = c.oid),
      'calls', (select coalesce(json_agg(distinct d.refobjid::text), '[]') from pg_depend d
        where ((d.classid = 'pg_constraint'::regclass and d.objid = x.con) or (d.classid = 'pg_class'::regclass and d.objid = x.ind)) and d.refclassid = 'pg_proc'::regclass
          and not exists (select from pg_depend e where e.classid = 'pg_proc'::regclass and e.objid = d.refobjid and e.deptype = 'e'))) order by x.kind, x.sql) from (
      select k.conname as name, k.contype::text as kind, format('alter table %I.%I add constraint %I %s', n.nspname, c.relname, k.conname, pg_get_constraintdef(k.oid)) as sql, k.oid as con, case when k.contype in ('u', 'x') then k.conindid end as ind,
        nullif(k.confrelid, 0)::text as target, array(select attname from pg_attribute where attrelid = k.confrelid and attnum = any(k.confkey)) as there
      from pg_constraint k where k.conrelid = c.oid and k.contype in ('c', 'u', 'x', 'f') and k.conparentid = 0
      union all
      select ic.relname, 'i', pg_get_indexdef(i.indexrelid), null, i.indexrelid, null, '{}'
      from pg_index i join pg_class ic on ic.oid = i.indexrelid join pg_am am on am.oid = ic.relam
      where i.indrelid = c.oid and i.indisvalid and not i.indisprimary and am.amname in ('btree', 'hash', 'gin', 'gist', 'brin')
        and not exists (select from pg_constraint k where k.conindid = i.indexrelid and k.conrelid = c.oid)) x)
)::text as shape
from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = to_regclass($1)`;

const isQuery = (x: unknown): x is PendingQuery<any> => typeof (x as { then?: unknown } | null)?.then === "function";
const isNames = (x: unknown): x is readonly string[] => Array.isArray(x) && x.every((n) => typeof n === "string");

/** What a table is given, once it is what it should be. */
function given(name: string, of: unknown): SyncedTable {
  if (typeof of !== "object" || of === null || isQuery(of)) throw new TypeError(`syncTables(): ${name} takes { where, columns, writable, deletable }, or { public: true }`);
  const { where, public: everyone, columns, writable, deletable, ...rest } = of as Record<string, unknown>;
  const [other] = Object.keys(rest);
  if (other !== undefined) throw new TypeError(`syncTables(): ${name} takes { where, columns, writable, deletable }, or { public: true }, and not ${other}`);
  for (const [option, names] of Object.entries({ columns, writable })) if (names !== undefined && !isNames(names)) throw new TypeError(`syncTables(): ${name}'s ${option} is a list of its columns: { ${option}: ["title"] }`);
  if (deletable !== undefined && typeof deletable !== "boolean") throw new TypeError(`syncTables(): ${name}'s deletable is true or false`);
  if (everyone !== undefined && everyone !== true) throw new TypeError(`syncTables(): ${name}'s public is true, or left out`);
  if (everyone && (where !== undefined || writable !== undefined || deletable)) throw new TypeError(`syncTables(): ${name} is public, for everyone to read and nobody to write, so it takes no where, writable or deletable`);
  return of as SyncedTable;
}

/** The condition a table is given, and what is wrong with one that would not tell users apart. */
function conditionOf(name: string, { where }: SyncedTable, { rls }: Row): Text | undefined {
  if (where === undefined) return undefined;
  if (!isQuery(where)) throw new TypeError(`syncTables(): ${name}'s where is a condition in SQL: { where: sql\`owner = \${userId}\` }`);
  const { text, parameters: params } = where;
  if (params.includes(undefined as never)) throw new TypeError(`syncTables(): a value in ${name}'s where is undefined`);
  if (!rls && !params.length && !readsSession(text)) throw new TypeError(`syncTables(): ${name}'s where names no user, so its rows would be everyone's. Give it one, { where: sql\`owner = \${userId}\` }, or if they are everyone's to read and nobody's to write, say { ${name}: { public: true } }`);
  return { text: `(${text}\n)`, params };
}

/** A query's text with its parameters numbered after `by` others: a `$1` in a string, a name or a comment is none. */
export function renumbered(text: string, by: number): string {
  if (!by) return text;
  return text.replace(/\be'(?:[^'\\]|''|\\[^])*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|--.*|\/\*[^]*?\*\/|(\$(?:[a-z_]\w*)?\$)[^]*?\1|\$(\d+)/gi, (all, _tag, n) => (n === undefined ? all : `$${Number(n) + by}`));
}

/** Reads the served tables as the user, and refuses what a device could not hold or nothing says whose it is. */
export async function served(user: Sql, tables: Synced, functions: readonly string[] = []): Promise<Served> {
  if (!isNames(functions)) throw new TypeError('syncTables(): functions is a list of names: ["touch"]');
  const asked: [string, SyncedTable][] = Array.isArray(tables) ? tables.map((t) => [t, {}]) : Object.entries((tables ?? {}) as Record<string, SyncedTable>).map(([name, of]) => [name, given(name, of)]);
  if (!asked.length) throw new TypeError('syncTables() takes the tables a device holds: ["lists"], or { todos: { writable: ["title"] } }');
  const read = await Promise.all(
    asked.map(async ([name, of]) => {
      const [found] = (await user.unsafe(CATALOG, [name]).values()) as unknown as string[][];
      if (!found) throw refuse("42P01", `there is no table ${name}, or its schema is not on this user's search_path`);
      return { row: JSON.parse(found[0]!) as Row, name, of };
    }),
  );
  const views = read.filter(({ row }) => row.kind === "v");
  for (const { row, name, of } of views) {
    if (Object.keys(of).length) throw new TypeError(`syncTables(): ${name} is a view, which shows the rows of the tables it reads: say on those what it is given`);
    if (!row.columns.some((c) => c.readable)) throw refuse("42501", `${row.role} may not read the view ${name}`);
  }
  const rows = read.filter(({ row }) => row.kind !== "v").map((r) => ({ ...r, where: conditionOf(r.name, r.of, r.row) }));
  if (!rows.length) throw new TypeError("syncTables() takes the tables a device holds, beside the views on them");

  const extensions = new Map<string, { name: string; schema: string }>();
  const enums = new Map<string, { schema: string; name: string; labels: string[] }>();
  /** What a column's own expression comes to depends on which functions a device has. */
  const expressed: { column: ColumnShape; of: Column; visible: Visible; writable: boolean; defaults: boolean }[] = [];
  /** The columns a device has of each table, by its oid. */
  const has = new Map<string, Visible>();

  const out = rows.map(({ row, name, of, where }): ServedTable => {
    if (row.kind !== "r" && row.kind !== "p") throw refuse("42809", `${name} is not a table: serve the tables beneath it`);
    if (row.policies && !row.rls) throw refuse("42501", `${name} has row-level security, which ${row.role} goes past. Give a client its policies apply to: { client: sql.as({ role, settings }) }`);
    if (!row.policies && !where && !of.public)
      throw refuse("42501", `nothing says whose the rows of ${name} are. Say so here, { ${name}: { where: sql\`owner = \${userId}\` } }, or that they are everyone's to read, { ${name}: { public: true } }, or turn on row-level security for it`);
    if (!row.styles) throw refuse("22023", "a device reads dates as Postgres's ISO DateStyle and the postgres IntervalStyle write them: set both on the database or the role");
    if (!row.key) throw refuse("42P16", `nothing tells the rows of ${name} apart, so a change made offline could reach the wrong one. Give it a key: alter table ${name} add column id uuid primary key default gen_random_uuid()`);
    for (const n of of.columns ?? []) {
      const c = row.columns.find((c) => c.name === n);
      if (!c) throw refuse("42703", `${name} has no column ${n}`);
      if (!c.readable) throw refuse("42501", `${row.role} may not read ${name}.${n}`);
    }
    const known = row.columns.filter((c) => (of.columns ? of.columns.includes(c.name) : c.readable));
    const visible: Visible = Object.assign(new Set(known.map((c) => c.name)), { whole: known.length === row.columns.length });
    has.set(row.oid, visible);
    for (const k of row.key) if (!visible.has(k)) throw refuse("42P16", `${name}'s key ${k} is ${of.columns ? "not among its columns" : `not readable by ${row.role}`}`);
    const writable = [...(of.writable ?? [])];
    for (const n of writable) {
      const c = row.columns.find((c) => c.name === n);
      if (!c) throw refuse("42703", `${name} has no column ${n} to write`);
      if (!visible.has(n)) throw refuse("42703", `${name}.${n} is writable, and not among the columns this user is sent`);
      if (c.generated) throw refuse("428C9", `${name}.${n} is generated, so nobody writes it`);
    }

    const sequences = new Map<string, string>();
    const shaped = known.map((c): ColumnShape => {
      if (c.extension) extensions.set(c.extension.name, c.extension);
      else if (c.enum) enums.set(`${c.enum.schema}.${c.enum.name}`, c.enum);
      else if (!c.builtin) throw refuse("0A000", `${name}.${c.name} is of type ${c.type}, a type of this database's own that a device cannot make. Name the others: { ${name}: { columns: [${known.filter((k) => k !== c).map((k) => JSON.stringify(k.name)).join(", ")}] } }`);
      const column: ColumnShape = { name: c.name, type: c.type, ...(c.sorted && { sorted: true }), notNull: c.not_null };
      if (c.generated) column.generated = null;
      else if (!c.insertable || (c.sequence && !writable.length)) column.later = true;
      else if (c.sequence) {
        column.ids = true;
        sequences.set(c.name, c.sequence);
      }
      expressed.push({ column, of: c, visible, writable: writable.length > 0, defaults: !!row.also?.some((a) => a.kind === "f" && / SET DEFAULT\b/.test(a.sql)) });
      return column;
    });
    const sql = `${quote(row.schema)}.${quote(row.name)}`;
    const ref = quote(row.name);
    return {
      id: `${row.schema}.${row.name}`,
      schema: row.schema,
      name: row.name,
      columns: shaped,
      key: row.key,
      writable,
      deletable: of.deletable === true,
      sql,
      types: new Map(known.map((c) => [c.name, c.type])),
      sequences,
      from: where ? { text: `(select ${known.map((c) => `${ref}.${quote(c.name)}`).join(", ")} from ${sql} ${ref} where ${where.text})`, params: where.params } : { text: sql, params: [] },
      guard: row.policies ? undefined : where,
      public: of.public === true,
      ref,
      made: new Set(known.filter((c) => row.key!.includes(c.name) && !c.sequence && another(c)).map((c) => c.name)),
      hidden: new Set((row.also ?? []).filter((a) => !sees(visible, a.uses)).map((a) => a.name)),
      adds: writable.length > 0 && row.columns.some((c) => c.insertable),
    };
  });

  return {
    tables: out,
    async shape() {
      const library = await carried(user, has, functions, views.map((v) => v.row.oid), new Set(expressed.flatMap(({ of }) => of.domain ?? [])));
      for (const e of library.enums) enums.set(`${e.schema}.${e.name}`, e);
      const runs = (calls: string[]) => calls.every((f) => library.functions.has(f));
      await Promise.all(
        expressed.map(async ({ column, of: c, visible, writable, defaults }) => {
          if (c.domain && library.domains.has(c.domain)) (column.domain = c.domain), (column.own = true);
          // Only a trigger of the app's adds a row to a table nobody writes, and only a foreign key gives one a default.
          const added = library.triggers.length > 0;
          // Such a row has an id of the device's own until the server's row comes.
          if (c.sequence && !writable && added) (column.default = `(- nextval('kybersql.writes'))::${c.type}`), (column.moves = true), delete column.later;
          if (c.expression === null || c.sequence || column.later) return;
          if (!c.generated && !writable && !added && !defaults) return void (column.later = true);
          const here = runs(c.callees) && !readsSession(c.expression) && !c.callees.some((f) => library.session.has(f)) && sees(visible, c.uses);
          if (here && c.callees.length) column.own = true;
          if (c.generated) column.generated = here ? c.expression : null;
          else if (here) (column.default = c.expression), another(c) && (column.moves = true);
          else if (another(c)) c.type === "uuid" ? ((column.default = "gen_random_uuid()"), (column.moves = true)) : (column.later = true);
          else if (!writable || c.definer) column.later = true;
          else
            // Its value for this user, which a row they add would show them.
            try {
              const [[value] = []] = (await user.unsafe(`select (${c.expression})::text`).values()) as unknown as (string | null)[][];
              if (value !== null && value !== undefined) column.default = `'${value.replaceAll("'", "''")}'::${c.type}`;
            } catch {
              column.later = true;
            }
        }),
      );
      for (const [i, { row, name }] of rows.entries())
        for (const c of out[i]!.adds ? out[i]!.columns : [])
          if (c.later && row.key!.includes(c.name) && !out[i]!.writable.includes(c.name))
            throw row.columns.find((r) => r.name === c.name)!.insertable
              ? refuse("42883", `a new row of ${name} has its key from the device, which cannot work out ${c.name}'s default: name the function it calls in functions, or list ${c.name} in writable`)
              : refuse("42501", `a new row of ${name} has its key from the device, and ${row.role} may not insert it: grant insert (${c.name}) on ${name} to ${row.role}`);
      // What only the server's trigger fills in, a device is not to be asked for.
      rows.forEach(({ row }, i) => {
        if (library.filled.has(row.oid)) for (const c of out[i]!.columns) if (c.notNull && c.default === undefined && !c.ids && c.generated === undefined && !row.key!.includes(c.name)) c.later = true;
      });
      const also = rows.flatMap(({ row }, i) =>
        (row.also ?? []).filter((a) => sees(has.get(row.oid), a.uses) && runs(a.calls) && (a.target === null || sees(has.get(a.target), a.there)) && (a.kind !== "c" || out[i]!.writable.length)),
      );
      // The server gives such a column another value than the device did, and what refers to the row by it would refer to none.
      for (const [i, { row }] of rows.entries())
        for (const { target, there, sql } of row.also ?? []) {
          const to = out[i]!.writable.length && target !== null ? rows.findIndex((r) => r.row.oid === target) : -1;
          const made = to < 0 ? undefined : out[to]!.columns.find((c) => there.includes(c.name) && c.moves && !out[to]!.key.includes(c.name) && !out[to]!.writable.includes(c.name));
          if (made && out[to]!.writable.length) throw refuse("42501", `${rows[i]!.name} refers to ${rows[to]!.name} by ${made.name}, which a new row is given by its default, once on the device and again on the server: list ${made.name} in ${rows[to]!.name}'s writable, so that it is the same one (${sql})`);
        }
      const shape = {
        search_path: rows[0]!.row.search_path,
        time_zone: rows[0]!.row.time_zone,
        extensions: [...extensions.values()],
        enums: [...enums.values()],
        tables: out.map(({ id, schema, name, columns, key, writable, deletable }): TableShape => ({ id, schema, name, columns, key, writable, deletable })),
        made: library.made,
        triggers: library.triggers,
        // A foreign key needs the unique constraint it points to.
        also: also.sort((a, b) => Number(a.kind === "f") - Number(b.kind === "f")).map((a) => a.sql),
      };
      return { hash: createHash("sha256").update(JSON.stringify(shape)).digest("base64url"), ...shape };
    },
  };
}

/** The columns a device has of a table. `whole`: all it has. */
type Visible = ReadonlySet<string> & { whole: boolean };
const sees = (visible: Visible | undefined, uses: string[]) => visible !== undefined && uses.every((c) => (c === "" ? visible.whole : visible.has(c)));
/** Whether a column's default is another value each time. */
const another = (c: Column) => c.moves || c.calls === "v";
