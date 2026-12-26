// What of the app's own SQL a device can run as its server does: functions, views, domains, enums and triggers.
//
// The rule is one, and nobody lists anything: what the user may use, and what needs no more than the tables
// a device holds, goes there as Postgres itself prints it. The rest stays the server's, and so does its text,
// which can say what a user is not to know. Where it is in doubt, it stays.
//
// A function's body is text to Postgres, which keeps no record of what it reads. So a function stays where its
// body names a relation, a column or a function that a device has not got, or reads the session, or builds SQL.
import type { Sql } from "../compat.ts";
import type { Made } from "./wire.ts";

const LIBRARY = `with synced as (select c.oid, c.relnamespace, n.nspname from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = any($1::text::oid[])),
  app as (select oid, nspname from pg_namespace where nspname !~ '^pg_' and nspname not in ('information_schema', 'kyber', 'kybersql')),
  me as (select oid, rolsuper from pg_roles where rolname = current_user)
select json_build_object(
  'functions', (select coalesce(json_agg(json_build_object('oid', p.oid::text, 'name', p.proname, 'schema', n.nspname, 'extension', x.extname, 'trigger', p.prorettype is not distinct from 'trigger'::regtype,
      'drop', format('routine if exists %I.%I(%s)', n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)),
      'sql', case when u.usable then pg_get_functiondef(p.oid) end, 'body', case when u.usable then p.prosrc end) order by p.oid), '[]')
    from pg_proc p join app n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
      left join pg_depend d on d.classid = 'pg_proc'::regclass and d.objid = p.oid and d.deptype = 'e' left join pg_extension x on x.oid = d.refobjid,
      -- A right to run it that somebody gave: its owner and a superuser have one that nothing takes away.
      lateral (select x.oid is null and p.prokind in ('f', 'p') and l.lanname in ('sql', 'plpgsql') and not p.prosecdef and p.prorettype is distinct from 'event_trigger'::regtype
        and not exists (select from unnest(p.proconfig) c where c not like 'search_path=%')
        and exists (select from aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a, me where a.privilege_type = 'EXECUTE' and (a.grantee = 0 or (a.grantee <> p.proowner and not me.rolsuper and pg_has_role(me.oid, a.grantee, 'usage')))) as usable) u
    where x.oid is null or not exists (select from pg_proc b where b.pronamespace = 'pg_catalog'::regnamespace and b.proname = p.proname)),
  'views', (select coalesce(json_agg(json_build_object('oid', c.oid::text, 'name', format('%I.%I', n.nspname, c.relname), 'schema', n.nspname, 'options', array_to_string(c.reloptions, ', '), 'sql', pg_get_viewdef(c.oid),
      'reads', (select coalesce(json_agg(distinct d.refobjid::text), '[]') from pg_rewrite r join pg_depend d on d.classid = 'pg_rewrite'::regclass and d.objid = r.oid where r.ev_class = c.oid and d.refclassid = 'pg_class'::regclass and d.refobjid <> c.oid),
      'calls', (select coalesce(json_agg(distinct d.refobjid::text), '[]') from pg_rewrite r join pg_depend d on d.classid = 'pg_rewrite'::regclass and d.objid = r.oid where r.ev_class = c.oid and d.refclassid = 'pg_proc'::regclass)) order by c.oid), '[]')
    from pg_class c join app n on n.oid = c.relnamespace where c.relkind = 'v' and has_table_privilege(c.oid, 'select')
      and not exists (select from pg_depend d where d.classid = 'pg_class'::regclass and d.objid = c.oid and d.deptype = 'e')),
  'domains', (select coalesce(json_agg(json_build_object('name', format('%I.%I', n.nspname, t.typname), 'schema', n.nspname,
      'sql', format('create domain %I.%I as %s%s', n.nspname, t.typname, format_type(t.typbasetype, t.typtypmod), (select string_agg(format(' constraint %I %s', k.conname, pg_get_constraintdef(k.oid)), '') from pg_constraint k where k.contypid = t.oid and k.contype = 'c')),
      -- One a column can be of here: every value the server has passes it.
      'whole', not t.typnotnull and not exists (select from pg_constraint k where k.contypid = t.oid and not k.convalidated),
      'calls', (select coalesce(json_agg(d.refobjid::text), '[]') from pg_constraint k join pg_depend d on d.classid = 'pg_constraint'::regclass and d.objid = k.oid and d.refclassid = 'pg_proc'::regclass where k.contypid = t.oid)) order by t.oid), '[]')
    from pg_type t join app n on n.oid = t.typnamespace where t.typtype = 'd' and n.oid in (select relnamespace from synced) and not exists (select from pg_depend d where d.classid = 'pg_type'::regclass and d.objid = t.oid and d.deptype = 'e')),
  'enums', (select coalesce(json_agg(json_build_object('schema', n.nspname, 'name', t.typname, 'labels', (select coalesce(json_agg(e.enumlabel order by e.enumsortorder), '[]') from pg_enum e where e.enumtypid = t.oid)) order by t.oid), '[]')
    from pg_type t join app n on n.oid = t.typnamespace where t.typtype = 'e' and not exists (select from pg_depend d where d.classid = 'pg_type'::regclass and d.objid = t.oid and d.deptype = 'e')),
  'triggers', (select coalesce(json_agg(json_build_object('table', t.tgrelid::text, 'function', t.tgfoid::text, 'sql', pg_get_triggerdef(t.oid), 'fills', t.tgtype & 7 = 7,
      'plain', t.tgconstraint = 0 and t.tgtype & 28 <> 0,
      'calls', (select coalesce(json_agg(d.refobjid::text), '[]') from pg_depend d where d.classid = 'pg_trigger'::regclass and d.objid = t.oid and d.refclassid = 'pg_proc'::regclass)) order by t.oid), '[]')
    from pg_trigger t where t.tgrelid in (select oid from synced) and not t.tgisinternal and t.tgenabled in ('O', 'A')),
  'relations', (select coalesce(json_agg(json_build_object('oid', c.oid::text, 'name', c.relname)), '[]') from pg_class c join app n on n.oid = c.relnamespace where c.relkind in ('r', 'p', 'v', 'm', 'f', 'S'))
)::text`;

interface Library {
  functions: { oid: string; name: string; schema: string; extension: string | null; trigger: boolean; drop: string; sql: string | null; body: string | null }[];
  views: { oid: string; name: string; schema: string; options: string | null; sql: string; reads: string[]; calls: string[] }[];
  domains: { name: string; schema: string; sql: string; whole: boolean; calls: string[] }[];
  enums: { schema: string; name: string; labels: string[] }[];
  /** `fills`: before a row is inserted. `plain`: not a constraint's, nor TRUNCATE's alone. */
  triggers: { table: string; function: string; sql: string; fills: boolean; plain: boolean; calls: string[] }[];
  relations: { oid: string; name: string }[];
}

export interface Carried {
  /** What needs no table, and so can be made before the tables that use it: functions by oid, and the domains a column can be of. */
  readonly first: { functions: ReadonlySet<string>; domains: ReadonlySet<string> };
  readonly before: Made[];
  readonly after: Made[];
  readonly enums: Library["enums"];
  readonly triggers: string[];
  /** The tables, by oid, with a trigger of the server's alone that fills in a row as it is inserted. */
  readonly filled: ReadonlySet<string>;
}

/** What reads the session, which on a device is nobody's. */
export const SESSION = /\b(current_setting|set_config|current_user|session_user|current_role|user|current_catalog|current_database|current_schema|inet_client_addr|pg_backend_pid|txid_current|pg_current_xact_id)\b/i;
/** What says something to whoever listens on the server, takes from its sequences, or runs SQL or reads a name that is not written out where it can be seen. */
const SERVERS = /\b(pg_notify|notify|nextval|currval|setval|lastval|copy|execute|\w+_to_xml\w*|to_reg\w+|reg(class|proc|procedure|type)|u&(?="))/i;

/** A string, one with escapes, a quoted name or a comment, each read past the marks of the others in it. */
const PARTS = /\be'(?:[^'\\]|''|\\[^])*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|--.*|\/\*[^]*?\*\//gi;
const uncommented = (sql: string) => sql.replace(PARTS, (part) => (/^(--|\/\*)/.test(part) ? " " : part));
const unquoted = (sql: string) => sql.replace(PARTS, (part) => (part.endsWith("'") ? "''" : part));
/** Finds any of the names in SQL, as a word or, where `called`, as a word before a parenthesis. */
function finder(names: Iterable<string>, called = false): (sql: string) => boolean {
  const all = [...new Set([...names].map((n) => n.toLowerCase()))];
  const plain = new Set(all.filter((n) => /^[a-z_][a-z0-9_$]*$/.test(n)));
  const odd = all.filter((n) => !plain.has(n));
  return (sql) => {
    const text = sql.toLowerCase();
    for (const [, word] of text.matchAll(called ? /([a-z_][a-z0-9_$]*)"?\s*\(/g : /([a-z_][a-z0-9_$]*)/g)) if (plain.has(word!)) return true;
    return odd.some((n) => text.includes(n));
  };
}

/** Reads the library as the user, and keeps what works with these tables, the extensions their columns need, and nothing else. `hidden` is the names of their columns a device is not sent. */
export async function carried(user: Sql, tables: readonly string[], extensions: ReadonlySet<string>, hidden: readonly string[]): Promise<Carried> {
  const [[text]] = (await user.unsafe(LIBRARY, [`{${tables.join(",")}}`]).values()) as unknown as [[string]];
  const { functions, views, domains, enums, triggers, relations } = JSON.parse(text) as Library;
  const code = new Map(functions.flatMap((f) => (f.sql === null ? [] : [[f.oid, uncommented(`${f.body}\n${f.sql}`)] as const])));
  const unsent = finder(hidden);

  let kept = functions.filter((f) => {
    const sql = code.get(f.oid);
    return sql !== undefined && !unsent(sql) && !SESSION.test(unquoted(sql)) && !SERVERS.test(unquoted(sql));
  });
  let seen = views.filter((v) => !unsent(v.sql) && !SESSION.test(unquoted(v.sql)));
  // Everything is kept until something it needs is not, which can undo another in its turn.
  for (let before = -1; before !== kept.length + seen.length; ) {
    before = kept.length + seen.length;
    const here = new Set([...tables, ...seen.map((v) => v.oid)]);
    const runs = new Set(kept.map((f) => f.oid));
    const names = new Set(relations.filter((r) => here.has(r.oid)).map((r) => r.name));
    const elsewhere = finder(relations.flatMap((r) => (here.has(r.oid) || names.has(r.name) ? [] : [r.name])));
    const calls = finder(functions.flatMap((f) => (runs.has(f.oid) || (f.extension !== null && extensions.has(f.extension)) ? [] : [f.name])), true);
    kept = kept.filter((f) => !elsewhere(code.get(f.oid)!) && !calls(unquoted(code.get(f.oid)!)));
    const still = new Set(kept.map((f) => f.oid));
    seen = seen.filter((v) => v.reads.every((r) => here.has(r)) && v.calls.every((c) => still.has(c)));
  }

  const runs = new Set(kept.map((f) => f.oid));
  const reads = finder(relations.map((r) => r.name));
  const first = kept.filter((f) => !f.trigger && !reads(code.get(f.oid)!));
  const alone = new Set(first.map((f) => f.oid));
  // One that calls another that reads a table reads it too.
  for (let before = -1; before !== alone.size; ) {
    before = alone.size;
    const later = finder(kept.flatMap((f) => (alone.has(f.oid) ? [] : [f.name])), true);
    for (const f of first) if (later(unquoted(code.get(f.oid)!))) alone.delete(f.oid);
  }

  const works = triggers.filter((t) => t.plain && runs.has(t.function) && t.calls.every((c) => runs.has(c)) && !unsent(t.sql) && !SESSION.test(unquoted(t.sql)));
  const fired = new Set(works.map((t) => t.function));
  const ofUse = kept.filter((f) => !f.trigger || fired.has(f.oid));
  const usable = domains.filter((d) => d.calls.every((c) => alone.has(c)));
  const made = (f: Library["functions"][number]): Made => ({ schema: f.schema, drop: `drop ${f.drop} cascade`, ...(f.trigger ? { sql: yielding(f.sql!, f.body!), or: f.sql! } : { sql: f.sql! }) });
  const mentions = ofUse.map((f) => code.get(f.oid)!).join("\n");
  return {
    first: { functions: alone, domains: new Set(usable.filter((d) => d.whole).map((d) => d.name)) },
    before: [...ofUse.filter((f) => alone.has(f.oid)).map(made), ...usable.map((d) => ({ schema: d.schema, drop: `drop domain if exists ${d.name} cascade`, sql: d.sql }))],
    after: [
      ...ofUse.filter((f) => !alone.has(f.oid)).map(made),
      ...seen.map((v) => ({ schema: v.schema, drop: `drop view if exists ${v.name} cascade`, sql: `create view ${v.name}${v.options ? ` with (${v.options})` : ""} as ${v.sql}` })),
    ],
    enums: enums.filter((e) => finder([e.name])(mentions)),
    triggers: works.map((t) => t.sql),
    filled: new Set(triggers.filter((t) => t.fills && !works.includes(t)).map((t) => t.table)),
  };
}

/** A trigger's function that leaves the row as it is where it needs what turns out not to be on the device: the server's own is still to see it. */
function yielding(sql: string, body: string): string {
  const at = sql.lastIndexOf(body);
  if (!body || at < 0) return sql;
  const block = body.replace(/(?:[;\s]|--.*|\/\*[^]*?\*\/)*$/, "");
  return `${sql.slice(0, at)}
begin
${block};
exception when undefined_function or undefined_table or undefined_column or undefined_object then
  if tg_op = 'DELETE' then return old; end if;
  return new;
end
${sql.slice(at + body.length)}`;
}
