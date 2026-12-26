// What of the app's own SQL a local database is sent: the functions and views the route names, and what those need.
//
// Nothing of it goes unasked. Its text can say what a user is not to know, and Postgres cannot say what a
// function's body reads: the app can, by naming it.
import type { Sql, TransactionSql } from "../compat.ts";
import { bare, rewritten } from "./sql.ts";
import type { Made } from "./wire.ts";

const SESSION = /(?<!\.)\buser\b|\b(current_setting|current_user|session_user|current_role|current_catalog|current_database|current_schema|inet_client_addr|pg_backend_pid|txid_current|pg_current_xact_id)\b/i;
/** Whether SQL reads the session, which in a local database is nobody's. A string that says so, or a column of the name, does not. */
export const readsSession = (sql: string) => SESSION.test(bare(sql));

const LIBRARY = `with app as (select oid, nspname from pg_namespace where nspname !~ '^pg_' and nspname not in ('information_schema', 'kyber', 'kybersql'))
select json_build_object(
  'functions', (select coalesce(json_agg(json_build_object('oid', p.oid::text, 'name', w.name, 'word', p.proname, 'schema', n.nspname, 'trigger', p.prorettype is not distinct from 'trigger'::regtype,
      'language', l.lanname, 'definer', p.prosecdef, 'runs', has_function_privilege(p.oid, 'execute'),
      'extension', exists (select from pg_depend d where d.classid = 'pg_proc'::regclass and d.objid = p.oid and d.deptype = 'e'),
      'drop', format('routine if exists %I.%I(%s)', n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)),
      'sql', case when p.prokind in ('f', 'p') then pg_get_functiondef(p.oid) end, 'body', p.prosrc) order by p.oid), '[]')
    from unnest($2::text::text[]) w(name) join pg_proc p on true join app n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
    where w.name = n.nspname || '.' || p.proname or (w.name = p.proname and pg_function_is_visible(p.oid))),
  'views', (select coalesce(json_agg(json_build_object('name', format('%I.%I', n.nspname, c.relname), 'schema', n.nspname, 'options', array_to_string(c.reloptions, ', '), 'sql', pg_get_viewdef(c.oid),
      'reads', (select coalesce(json_agg(distinct jsonb_build_object('oid', d.refobjid::text, 'name', d.refobjid::regclass::text, 'column', a.attname)), '[]') from pg_rewrite r join pg_depend d on d.classid = 'pg_rewrite'::regclass and d.objid = r.oid
        left join pg_attribute a on a.attrelid = d.refobjid and a.attnum = d.refobjsubid and d.refobjsubid > 0 where r.ev_class = c.oid and d.refclassid = 'pg_class'::regclass and d.refobjid <> c.oid),
      'calls', (select coalesce(json_agg(distinct jsonb_build_object('oid', d.refobjid::text, 'name', d.refobjid::regproc::text)), '[]') from pg_rewrite r join pg_depend d on d.classid = 'pg_rewrite'::regclass and d.objid = r.oid where r.ev_class = c.oid and d.refclassid = 'pg_proc'::regclass
        and not exists (select from pg_depend e where e.classid = 'pg_proc'::regclass and e.objid = d.refobjid and e.deptype = 'e'))) order by c.oid), '[]')
    from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = any($3::text::oid[])),
  'domains', (select coalesce(json_agg(json_build_object('name', format('%I.%I', n.nspname, t.typname), 'word', t.typname, 'schema', n.nspname,
      'sql', format('create domain %I.%I as %s%s', n.nspname, t.typname, format_type(t.typbasetype, t.typtypmod), (select string_agg(format(' constraint %I %s', k.conname, pg_get_constraintdef(k.oid)), '') from pg_constraint k where k.contypid = t.oid and k.contype = 'c')),
      -- One a column can be of here: every value the server has passes it.
      'whole', not t.typnotnull and not exists (select from pg_constraint k where k.contypid = t.oid and not k.convalidated),
      'calls', (select coalesce(json_agg(d.refobjid::text), '[]') from pg_constraint k join pg_depend d on d.classid = 'pg_constraint'::regclass and d.objid = k.oid and d.refclassid = 'pg_proc'::regclass where k.contypid = t.oid)) order by t.oid), '[]')
    from pg_type t join app n on n.oid = t.typnamespace where t.typtype = 'd' and has_schema_privilege(n.oid, 'usage') and has_type_privilege(t.oid, 'usage') and not exists (select from pg_depend d where d.classid = 'pg_type'::regclass and d.objid = t.oid and d.deptype = 'e')),
  'enums', (select coalesce(json_agg(json_build_object('schema', n.nspname, 'name', t.typname, 'labels', (select coalesce(json_agg(e.enumlabel order by e.enumsortorder), '[]') from pg_enum e where e.enumtypid = t.oid)) order by t.oid), '[]')
    from pg_type t join app n on n.oid = t.typnamespace where t.typtype = 'e' and has_schema_privilege(n.oid, 'usage') and has_type_privilege(t.oid, 'usage') and not exists (select from pg_depend d where d.classid = 'pg_type'::regclass and d.objid = t.oid and d.deptype = 'e')),
  'triggers', (select coalesce(json_agg(json_build_object('table', t.tgrelid::text, 'function', t.tgfoid::text, 'sql', pg_get_triggerdef(t.oid), 'fills', t.tgtype & 7 = 7,
      -- Not a constraint's, nor TRUNCATE's alone.
      'plain', t.tgconstraint = 0 and t.tgtype & 28 <> 0,
      'uses', (select coalesce(json_agg(a.attname), '[]') from pg_depend d join pg_attribute a on a.attrelid = d.refobjid and a.attnum = d.refobjsubid where d.classid = 'pg_trigger'::regclass and d.objid = t.oid and d.refclassid = 'pg_class'::regclass and d.refobjid = t.tgrelid and d.refobjsubid > 0),
      'calls', (select coalesce(json_agg(d.refobjid::text), '[]') from pg_depend d where d.classid = 'pg_trigger'::regclass and d.objid = t.oid and d.refclassid = 'pg_proc'::regclass)) order by t.oid), '[]')
    from pg_trigger t where t.tgrelid = any($1::text::oid[]) and not t.tgisinternal and t.tgenabled in ('O', 'A'))
)::text`;

interface Library {
  functions: { oid: string; name: string; word: string; schema: string; trigger: boolean; language: string; definer: boolean; runs: boolean; extension: boolean; drop: string; sql: string | null; body: string }[];
  views: { name: string; schema: string; options: string | null; sql: string; reads: { oid: string; name: string; column: string | null }[]; calls: { oid: string; name: string }[] }[];
  domains: { name: string; word: string; schema: string; sql: string; whole: boolean; calls: string[] }[];
  enums: { schema: string; name: string; labels: string[] }[];
  /** `fills`: before a row is inserted. */
  triggers: { table: string; function: string; sql: string; fills: boolean; plain: boolean; uses: string[]; calls: string[] }[];
}

interface Carried {
  /** The functions a local database has, by oid. */
  readonly functions: ReadonlySet<string>;
  /** Those of them that read the session, themselves or by another they name. */
  readonly session: ReadonlySet<string>;
  /** The domains a column can be of there. */
  readonly domains: ReadonlySet<string>;
  readonly made: Made[];
  readonly enums: Library["enums"];
  readonly triggers: string[];
  /** The tables, by oid, with a trigger of the server's alone that fills in a row as it is inserted. */
  readonly filled: ReadonlySet<string>;
}

/** A query's rows, each its values as Postgres's text. */
export const texts = async <T extends unknown[] = string[]>(sql: Sql | TransactionSql, text: string, params: readonly unknown[] = []): Promise<T[]> => (await sql.unsafe(text, params as never[]).values()) as unknown as T[];

export function refuse(code: string, message: string): Error {
  return Object.assign(new Error(`syncTables(): ${message}`), { code });
}

/** Whether SQL has the name in it. */
const mentions = (sql: string, word: string) => new RegExp(`(?<!\\w)${word.replace(/\W/g, "\\$&")}(?!\\w)`, "i").test(sql);
/** SQL without what its strings and comments say. A quoted name is still one of its words. */
const spoken = (sql: string) => rewritten(sql, (piece) => (piece[0] === '"' ? piece : " "));
/** A function's SQL with its body's own strings and comments gone, and not its body as one of them. */
const code = (f: { sql: string | null; body: string }) => (f.body ? `${spoken(f.sql!.replace(f.body, () => ""))}\n${spoken(f.body)}` : spoken(f.sql!));

/** Reads what the route names. `columns` is what a local database has of each table, by its oid, and `domains` what those columns are of. */
export async function carried(user: Sql, columns: ReadonlyMap<string, ReadonlySet<string>>, functions: readonly string[], views: readonly string[], domains: ReadonlySet<string>): Promise<Carried> {
  const array = (list: Iterable<string>) => `{${[...list].map((x) => JSON.stringify(x)).join(",")}}`;
  const [found] = await texts(user, LIBRARY, [array(columns.keys()), array(new Set(functions)), array(views)]);
  const library = JSON.parse(found![0]!) as Library;

  for (const name of functions) {
    const found = library.functions.filter((f) => f.name === name);
    if (!found.length) throw refuse("42883", `there is no function ${name}, or its schema is not on this user's search_path`);
    for (const f of found) {
      if (f.extension) throw refuse("0A000", `${name} is an extension's, which the local database has with the extension: postgres(url, { pglite: { extensions } })`);
      if (f.sql === null || !["sql", "plpgsql"].includes(f.language)) throw refuse("0A000", `${name} cannot run in the local database, which runs functions and procedures in SQL and PL/pgSQL`);
      if (f.definer) throw refuse("42501", `${name} is security definer: it does what its user may not, so it stays on the server. Take it out of functions`);
      if (!f.trigger && !f.runs) throw refuse("42501", `${name} is not one this user may run`);
    }
  }
  const named = new Set(library.functions.map((f) => f.oid));
  for (const v of library.views) {
    for (const r of v.reads) {
      const has = columns.get(r.oid);
      if (!has && !views.includes(r.oid)) throw refuse("42P01", `the view ${v.name} reads ${r.name}, which is not among the tables`);
      if (has && r.column !== null && !has.has(r.column)) throw refuse("42703", `the view ${v.name} reads ${r.name}.${r.column}, which this user is not sent`);
    }
    for (const c of v.calls) if (!named.has(c.oid)) throw refuse("42883", `the view ${v.name} calls ${c.name}, which is not among the functions`);
  }

  const session = new Set<Library["functions"][number]>();
  for (let n = -1; n !== session.size; ) {
    n = session.size;
    for (const f of library.functions) if (readsSession(code(f)) || [...session].some((s) => mentions(code(f), s.word))) session.add(f);
  }

  const works = library.triggers.filter((t) => t.plain && t.calls.every((c) => named.has(c)) && t.uses.every((c) => columns.get(t.table)!.has(c)));
  const fired = new Set(works.map((t) => t.function));
  const sent = library.functions.filter((f) => !f.trigger || fired.has(f.oid));
  const bodies = sent.map(code).join("\n");
  const kept = library.domains.filter((d) => d.calls.every((c) => named.has(c)) && (domains.has(d.name) || mentions(bodies, d.word)));
  return {
    functions: named,
    session: new Set([...session].map((f) => f.oid)),
    domains: new Set(kept.filter((d) => d.whole).map((d) => d.name)),
    made: [
      ...sent.map((f): Made => ({ schema: f.schema, drop: `drop ${f.drop} cascade`, ...(f.trigger ? { sql: yielding(f.sql!, f.body), or: f.sql! } : { sql: f.sql! }) })),
      ...kept.map((d) => ({ schema: d.schema, drop: `drop domain if exists ${d.name} cascade`, sql: d.sql })),
      ...library.views.map((v) => ({ schema: v.schema, drop: `drop view if exists ${v.name} cascade`, sql: `create view ${v.name}${v.options ? ` with (${v.options})` : ""} as ${v.sql}` })),
    ],
    enums: library.enums.filter((e) => mentions(bodies, e.name)),
    triggers: works.map((t) => t.sql),
    filled: new Set(library.triggers.filter((t) => t.fills && !works.includes(t)).map((t) => t.table)),
  };
}

/** A trigger's function that leaves the row as it is where it needs what is not in the local database, a value only the server has among that: the server's own is still to see it. */
function yielding(sql: string, body: string): string {
  const at = sql.lastIndexOf(body);
  if (!body || at < 0) return sql;
  const block = body.replace(/(?:[;\s]|--.*|\/\*[^]*?\*\/)*$/, "");
  return `${sql.slice(0, at)}
begin
${block};
exception when undefined_function or undefined_table or undefined_column or undefined_object or not_null_violation then
  if tg_op = 'DELETE' then return old; end if;
  return new;
end
${sql.slice(at + body.length)}`;
}
