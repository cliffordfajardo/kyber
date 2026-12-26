// The device's side of sync, as SQL: what records each local write, and what puts the server's rows
// and the writes it has not taken yet back together. Plain Postgres, made from the server's shape.
//
// `changes` is the outbox, a row for each row a local transaction wrote, in the transaction itself.
// `asked` holds, while a statement runs, each write as it was made, where the app's own triggers run here.
// `base` is the server's version of every row the outbox touches, null where the server has none. When
// the server says anything, `restore()` puts the base back, the server's changes go in, and `replay()`
// takes a new base and makes the outbox's writes over it again. All of that is one transaction, so
// nobody reads a state in between.
import { type ColumnShape, type Made, type Shape, type TableShape } from "./wire.ts";

export const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;
export const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;
const named = (t: TableShape) => `${quote(t.schema)}.${quote(t.name)}`;

export const STORE = `
create schema if not exists kybersql;
create table if not exists kybersql.device (one bool primary key default true check (one), id uuid not null, owner text not null, seq bigint not null default 0, tag text, shape text);
create sequence if not exists kybersql.writes;
create table if not exists kybersql.changes (
  id bigint primary key default nextval('kybersql.writes'), seq bigint not null, xid xid8 not null default pg_current_xact_id(),
  tab text not null, kind text not null, key jsonb not null, new jsonb, old jsonb, needs bigint, cascaded bool not null, asked jsonb);
create index if not exists changes_xid on kybersql.changes (xid);
create index if not exists changes_seq on kybersql.changes (seq);
create index if not exists changes_key on kybersql.changes (tab, key);
create table if not exists kybersql.cascades (xid xid8 not null default pg_current_xact_id(), tab text not null, row text not null);
create table if not exists kybersql.asked (id bigint primary key default nextval('kybersql.writes'), xid xid8 not null default pg_current_xact_id(), tab text not null, op text not null, old jsonb, row jsonb, asked jsonb);
create table if not exists kybersql.base (tab text, key jsonb, row jsonb, primary key (tab, key));
create table if not exists kybersql.refused (seq bigint primary key, refusal jsonb not null, changes jsonb not null);
create table if not exists kybersql.ids (at bigint generated always as identity primary key, tab text not null, col text not null, id text not null);
create table if not exists kybersql.tables (id text primary key, put text not null, upd text, del text not null, row text not null);

create or replace function kybersql.next_id(t text, c text) returns text language plpgsql as $$
declare v text;
begin
  delete from kybersql.ids where at = (select min(at) from kybersql.ids where tab = t and col = c) returning id into v;
  if v is null then
    raise exception 'the ids the server handed this device for %.% have run out: it gets more when it next connects', t, c using errcode = '55000';
  end if;
  return v;
end $$;

create or replace function kybersql.no_truncate() returns trigger language plpgsql as $$
begin
  raise exception 'TRUNCATE says nothing of the rows it removes, so the server could not be told: use DELETE' using errcode = '0A000';
end $$;

create or replace function kybersql.cascade() returns trigger language plpgsql as $$
begin
  insert into kybersql.cascades (tab, row) values (tg_table_schema || '.' || tg_table_name, old::text);
  if tg_op = 'DELETE' then return old; end if;
  return new;
end $$;

create or replace function kybersql.restore() returns void language plpgsql as $$
declare r record;
begin
  for r in select t.del, b.key from kybersql.base b join kybersql.tables t on t.id = b.tab loop
    execute r.del using r.key;
  end loop;
  for r in select t.put, b.row from kybersql.base b join kybersql.tables t on t.id = b.tab where b.row is not null loop
    execute r.put using r.row;
  end loop;
end $$;

create or replace function kybersql.replay() returns void language plpgsql as $$
declare r record; s bigint; j jsonb; moved jsonb;
begin
  delete from kybersql.base;
  for r in select distinct c.tab, c.key, t.row from kybersql.changes c join kybersql.tables t on t.id = c.tab loop
    j := null;
    execute r.row into j using r.key;
    insert into kybersql.base values (r.tab, r.key, j);
  end loop;
  for s in select distinct seq from kybersql.changes order by 1 loop
    begin
      for r in select c.kind, c.key, c.new, t.put, t.upd, t.del, t.row from kybersql.changes c join kybersql.tables t on t.id = c.tab where c.seq = s order by c.id loop
        if r.kind = 'insert' then execute r.put using r.new;
        elsif r.kind = 'delete' then execute r.del using r.key;
        else
          -- The server can show the row under its new key before it says it took the write that moved it.
          select r.key || jsonb_object_agg(n.key, n.value) into moved from jsonb_each(r.new) n where r.key ? n.key;
          if moved <> r.key then
            execute r.row into j using r.key;
            if j is not null then execute r.del using moved; end if;
          end if;
          execute r.upd using r.key, r.new;
        end if;
      end loop;
    exception when others then
      null; -- It clashes with what the server now has. It is still sent: the server says what becomes of it.
    end;
  end loop;
end $$;`;

/** Its value is worked out here, by the device's own Postgres. */
const computed = (c: ColumnShape) => typeof c.generated === "string";
const held = (t: TableShape) => t.columns.filter((c) => !computed(c));
const typeOf = (t: TableShape, name: string) => t.columns.find((c) => c.name === name)!.type;
const matches = (t: TableShape, value: (k: string, i: number) => string) => t.key.map((k, i) => `t.${quote(k)} = (${value(k, i)})::${typeOf(t, k)}`).join(" and ");
/** By name: the table's key can be of other columns, or in another order, by the time the server is told. */
const matchesKey = (t: TableShape) => matches(t, (k) => `$1->>${literal(k)}`);
const keyOf = (t: TableShape, row: string) => json(t.columns.filter((c) => t.key.includes(c.name)), row);
const json = (columns: ColumnShape[], row: string) =>
  columns.length ? `jsonb_object(array[${columns.map((c) => literal(c.name)).join(", ")}], array[${columns.map((c) => `${row}.${quote(c.name)}::text`).join(", ")}])` : "'{}'::jsonb";

function statements(t: TableShape): { put: string; upd: string; del: string; row: string } {
  const columns = held(t);
  const free = columns.filter((c) => !t.key.includes(c.name));
  return {
    put: `insert into ${named(t)} (${columns.map((c) => quote(c.name)).join(", ")}) values (${columns.map((c) => `($1->>${literal(c.name)})::${c.type}`).join(", ")})
      on conflict (${t.key.map(quote).join(", ")}) do ${free.length ? `update set ${free.map((c) => `${quote(c.name)} = excluded.${quote(c.name)}`).join(", ")}` : "nothing"}`,
    upd: `update ${named(t)} t set ${columns.map((c) => `${quote(c.name)} = case when $2 ? ${literal(c.name)} then ($2->>${literal(c.name)})::${c.type} else t.${quote(c.name)} end`).join(", ")} where ${matchesKey(t)}`,
    del: `delete from ${named(t)} t where ${matchesKey(t)}`,
    row: `select ${json(columns, "t")} from ${named(t)} t where ${matchesKey(t)}`,
  };
}

function column(t: TableShape, c: ColumnShape): string {
  const value = computed(c)
    ? ` generated always as (${c.generated}) stored`
    : c.ids
      ? ` default kybersql.next_id(${literal(t.id)}, ${literal(c.name)})::${c.type}`
      : c.default !== undefined
        ? ` default ${c.default}`
        : "";
  // PGlite sorts by bytes unless told otherwise. Unicode's own order is the one it has, and what most languages' come to.
  const type = `${c.domain ?? c.type}${c.sorted ? ' collate "unicode"' : ""}`;
  // What only the server can fill in is null here until it has.
  return `${quote(c.name)} ${type}${value}${c.notNull && !c.later && c.generated === undefined ? " not null" : ""}`;
}

/** What the server's tables need here before they are made: schemas, extensions and enums. */
export function typesOf(shape: Shape): string[] {
  const schemas = new Set([...shape.extensions, ...shape.enums, ...shape.tables, ...shape.made].map((x) => x.schema));
  return [
    ...[...schemas].map((s) => `create schema if not exists ${quote(s)}`),
    ...shape.extensions.map((e) => `create extension if not exists ${quote(e.name)} schema ${quote(e.schema)}`),
    ...shape.enums.map((e) => `create type ${quote(e.schema)}.${quote(e.name)} as enum (${e.labels.map(literal).join(", ")})`),
  ];
}

/** The same tables with nothing of the app's own in them, for a device that could not make it: what it works out is left to the server. */
export const plainer = (shape: Shape): Shape => ({
  ...shape,
  tables: shape.tables.map((t) => ({
    ...t,
    columns: t.columns.map(({ own, domain, default: value, ...c }) => (own ? { ...c, ...(c.generated === undefined ? { later: true as const } : { generated: null }) } : { ...c, ...(value !== undefined && { default: value }) })),
  })),
});

/** The table itself, as a device makes it. */
export const createTable = (t: TableShape) => `create table ${named(t)} (${[...t.columns.map((c) => column(t, c)), `primary key (${t.key.map(quote).join(", ")})`].join(", ")})`;

/** Raises what the server would answer, and says what to write there. */
const refuses = (message: string) => `raise exception using errcode = '42501', message = ${message}`;
const saying = (t: TableShape, option: string) => `syncTables() says what a user may write, { ${t.name}: { ${option} } }`;

/**
 * Refuses, as it is made, a write the server would: to a table or a column the route does not say a user may write.
 * Only the user's own statements. What a trigger or a cascade writes is not sent, and is the server's to do again.
 */
function guards(t: TableShape, i: number): string[] {
  const free = t.columns.filter((c) => !computed(c) && !t.writable.includes(c.name));
  const no = (c: ColumnShape) => refuses(literal(c.generated === undefined ? `${t.name}.${c.name} is not a column to write in this browser: ${saying(t, `writable: [${[...t.writable, c.name].map((n) => JSON.stringify(n)).join(", ")}]`)}` : `${t.name}.${c.name} is generated by the server, so nobody writes it`));
  // A value that is the default's own is no value of the user's: the server gives the column one again.
  const given = (c: ColumnShape) => `new.${quote(c.name)} is not null${c.default === undefined ? "" : ` and new.${quote(c.name)}::text is distinct from ((${c.default})::${c.type})::text`}`;
  const added = free.filter((c) => !c.ids && !c.moves);
  const shut = [...(t.writable.length ? [] : ["insert", "update"]), ...(t.deletable ? [] : ["delete"])];
  return [
    ...(shut.length
      ? [
          `create or replace function kybersql.shut_${i}() returns trigger language plpgsql as $shut$
    begin
      if tg_op = 'DELETE' then ${refuses(literal(`${t.name} has no rows to delete in this browser: ${saying(t, "deletable: true")}`))}; end if;
      ${refuses(literal(`${t.name} is not a table to write in this browser: ${saying(t, 'writable: ["a_column"]')}`))};
    end $shut$`,
          `create trigger " kybersql_shut" before ${shut.join(" or ")} on ${named(t)} for each statement when (pg_trigger_depth() = 0) execute function kybersql.shut_${i}()`,
        ]
      : []),
    ...(t.writable.length && free.length
      ? [
          `create or replace function kybersql.guard_${i}() returns trigger stable language plpgsql as $guard$
    begin
      if tg_op = 'INSERT' then
        ${added.map((c) => `if ${given(c)} then ${no(c)}; end if;`).join("\n        ")}
      else
        ${free.map((c) => `if new.${quote(c.name)}::text is distinct from old.${quote(c.name)}::text then ${no(c)}; end if;`).join("\n        ")}
      end if;
      return new;
    end $guard$`,
          `create trigger " kybersql_a_guard" before insert or update on ${named(t)} for each row when (pg_trigger_depth() = 0) execute function kybersql.guard_${i}()`,
        ]
      : []),
  ];
}

/** What makes the server's tables here, each with the triggers that record its writes. */
export function tablesOf(shape: Shape): string[] {
  return [
    ...shape.tables.flatMap((t, i) => {
      const s = statements(t);
      const sent = held(t).filter((c) => c.generated === undefined);
      const later = sent.filter((c) => c.later).map((c) => c.name);
      /** What of a new row is the server's to say. The device's own is a guess, shown until then and never sent. */
      const unsaid = sent.filter((c) => !c.ids && !t.writable.includes(c.name) && !(t.key.includes(c.name) && (c.moves || c.default === undefined))).map((c) => c.name);
      const names = (list: string[]) => `array[${list.map(literal).join(", ")}]::text[]`;
      return [
        createTable(t),
        `insert into kybersql.tables values (${[t.id, s.put, s.upd, s.del, s.row].map(literal).join(", ")})`,
        `create or replace function kybersql.capture_${i}() returns trigger language plpgsql as $capture$
        declare
          s bigint; at bigint; a jsonb; k jsonb; was jsonb; n jsonb; o jsonb; d jsonb; needs bigint; cascaded bool := pg_trigger_depth() > 1;
        begin
          if tg_op <> 'INSERT' then
            delete from kybersql.cascades c where c.xid = pg_current_xact_id() and c.tab = ${literal(t.id)} and c.row = old::text;
            cascaded := cascaded or found;
          end if;
          if tg_op = 'UPDATE' then
            k := ${keyOf(t, "new")}; was := ${keyOf(t, "old")};
            n := ${json(sent, "new")}; o := ${json(sent, "old")};
            ${asked(t)}
            select jsonb_object_agg(e.key, e.value), jsonb_object_agg(e.key, o->e.key) into n, d from jsonb_each(n) e where e.value is distinct from o->e.key;
            if n is null then return null; end if;
            if a is not null then select coalesce(jsonb_object_agg(e.key, e.value), '{}') into a from jsonb_each(a) e where e.value is distinct from o->e.key; end if;
          elsif tg_op = 'INSERT' then
            k := ${keyOf(t, "new")}; n := ${json(sent, "new")};
            ${asked(t)}
          else
            was := ${keyOf(t, "old")}; o := ${json(sent, "old")};
            ${asked(t)}
          end if;
          select c.seq into s from kybersql.changes c where c.xid = pg_current_xact_id() limit 1;
          if s is null then update kybersql.device set seq = seq + 1 returning seq into s; end if;
          if tg_op <> 'INSERT' then insert into kybersql.base values (${literal(t.id)}, was, ${json(held(t), "old")}) on conflict do nothing; end if;
          if tg_op <> 'INSERT' then
            -- The write that made this row here, or gave it this key: where that is refused, the key is another row's or none's.
            select max(c.seq) into needs from kybersql.changes c where c.tab = ${literal(t.id)} and c.key = was and c.seq < s and (c.kind = 'insert' or c.new = '{}');
          end if;
          if k is distinct from was and k is not null then insert into kybersql.base values (${literal(t.id)}, k, null) on conflict do nothing; end if;
          if tg_op = 'UPDATE' then
            insert into kybersql.changes (id, seq, tab, kind, key, new, old, needs, cascaded, asked) values (coalesce(at, nextval('kybersql.writes')), s, ${literal(t.id)}, 'update', was, n, d, needs, cascaded, a);
            -- The key it moved to is one the outbox touches too, and nothing the server is to be told twice.
            if k <> was then insert into kybersql.changes (seq, tab, kind, key, new, cascaded) values (s, ${literal(t.id)}, 'update', k, '{}', true); end if;
          elsif tg_op = 'DELETE' then
            -- What else the server made of a row this device wrote is no one's conflict: only the columns the user writes say that.
            if exists (select from kybersql.changes c where c.tab = ${literal(t.id)} and c.key = was) then
              select coalesce(jsonb_object_agg(e.key, e.value), '{}') into a from jsonb_each(o) e where e.key = any(${names(t.writable)});
            end if;
            insert into kybersql.changes (id, seq, tab, kind, key, old, needs, cascaded, asked) values (coalesce(at, nextval('kybersql.writes')), s, ${literal(t.id)}, 'delete', was, o, needs, cascaded, a);
          else
            -- The row has one key on both sides, wherever its key was made up here.
            if a is not null then a := a || (select coalesce(jsonb_object_agg(e.key, e.value), '{}') from jsonb_each(k) e where a->e.key = 'null'); end if;
            ${later.length ? ["n", "a"].map((x) => `${x} := ${x} - array(select key from jsonb_each(${x}) where value = 'null' and key = any(array[${later.map(literal).join(", ")}]));`).join(" ") : ""}
            ${unsaid.length ? `a := coalesce(a, n) - ${names(unsaid)};` : ""}
            insert into kybersql.changes (id, seq, tab, kind, key, new, cascaded, asked) values (coalesce(at, nextval('kybersql.writes')), s, ${literal(t.id)}, 'insert', k, n, cascaded, a);
          end if;
          perform pg_notify('kybersql', '');
          return null;
        end $capture$`,
        ...guards(t, i),
        // A foreign key's cascade is the server's to make again. Only before its row is written does the depth tell it from the user's own statement.
        `create trigger kybersql_cascade before update or delete on ${named(t)} for each row when (pg_trigger_depth() > 0) execute function kybersql.cascade()`,
        `create trigger kybersql_capture after insert or update or delete on ${named(t)} for each row execute function kybersql.capture_${i}()`,
        ...(shape.triggers.length ? asking(t, i, sent) : []),
        `create trigger kybersql_no_truncate before truncate on ${named(t)} for each statement execute function kybersql.no_truncate()`,
      ];
    }),
  ];
}

/** What `asking()` noted of this write. */
const asked = (t: TableShape) =>
  `delete from kybersql.asked q where q.id = (select min(q.id) from kybersql.asked q where q.xid = pg_current_xact_id() and q.tab = ${literal(t.id)} and q.op = tg_op and q.old is not distinct from o and q.row is not distinct from n)
              returning q.id, q.asked into at, a;`;

/**
 * Notes each write as it is made, for an app whose own triggers run here.
 *
 * What the statement asked for, where those triggers then change the row: the server is sent that, and its triggers
 * do the rest there. Sent what they did here, `updated_at` would be everyone's conflict.
 *
 * And its place among the writes, with the row as it was. `capture` hears of a row only when its whole statement is
 * done, and a trigger on an earlier row can have written it again by then.
 *
 * Triggers run in the order of their names, so between these two it is one row's that run.
 */
const asking = (t: TableShape, i: number, sent: ColumnShape[]) => {
  const unmade = `insert into kybersql.base select ${literal(t.id)}, ${keyOf(t, "new")}, null where not exists (select from ${named(t)} t where ${t.key.map((k) => `t.${quote(k)} = new.${quote(k)}`).join(" and ")}) on conflict do nothing;`;
  return [
    `create or replace function kybersql.asks_${i}() returns trigger language plpgsql as $asks$
    begin
      perform set_config('kybersql.asked_' || pg_trigger_depth(), (${json(sent, "new")})::text, true);
      return new;
    end $asks$`,
    `create or replace function kybersql.asked_${i}() returns trigger language plpgsql as $asked$
    declare a jsonb; n jsonb; o jsonb;
    begin
      delete from kybersql.asked where xid <> pg_current_xact_id();
      if tg_op <> 'DELETE' then
        a := current_setting('kybersql.asked_' || pg_trigger_depth())::jsonb;
        n := ${json(sent, "new")};
      end if;
      if tg_op <> 'INSERT' then
        o := ${json(sent, "old")};
        insert into kybersql.base values (${literal(t.id)}, ${keyOf(t, "old")}, ${json(held(t), "old")}) on conflict do nothing;
      end if;
      if tg_op = 'INSERT' then ${unmade}
      elsif tg_op = 'UPDATE' then if ${keyOf(t, "new")} <> ${keyOf(t, "old")} then ${unmade} end if;
      end if;
      insert into kybersql.asked (tab, op, old, row, asked) values (${literal(t.id)}, tg_op, o, n, nullif(a, n));
      if tg_op = 'DELETE' then return old; end if;
      return new;
    end $asked$`,
    `create trigger " kybersql_asks" before insert or update on ${named(t)} for each row execute function kybersql.asks_${i}()`,
    `create trigger "~~kybersql_asked" before insert or update or delete on ${named(t)} for each row execute function kybersql.asked_${i}()`,
  ];
};

/** What makes one of the app's own: each way to try, the best first. */
export const waysOf = (made: Made): string[] => (made.or === undefined ? [made.sql] : [made.sql, made.or]);

/** Takes everything here away, the app's own tables with it: the next to open this database is someone else. */
export const CLEAR = `do $$ declare s text; begin
  for s in select nspname from pg_namespace where nspname !~ '^pg_' and nspname <> 'information_schema' loop execute format('drop schema %I cascade', s); end loop;
  create schema public;
  perform lo_unlink(oid) from pg_largeobject_metadata;
end $$`;

/** What takes the server's tables away again. */
export function dropOf(shape: Shape): string[] {
  return [
    ...shape.tables.map((t) => `drop table if exists ${named(t)} cascade`),
    ...shape.enums.map((e) => `drop type if exists ${quote(e.schema)}.${quote(e.name)} cascade`),
    "delete from kybersql.tables",
    "delete from kybersql.base",
  ];
}

/** Rows as the server sent them, `$1` a JSON array of arrays of text. */
export const insertRows = (t: TableShape) => {
  const columns = t.columns.flatMap((c, i) => (computed(c) ? [] : [{ c, i }]));
  return `insert into ${named(t)} (${columns.map(({ c }) => quote(c.name)).join(", ")}) select ${columns.map(({ c, i }) => `(r->>${i})::${c.type}`).join(", ")} from jsonb_array_elements($1::text::jsonb) r`;
};
/** `$1` a JSON array of keys, each a `text[]` as text. */
export const deleteRows = (t: TableShape) => `delete from ${named(t)} t using jsonb_array_elements_text($1::text::jsonb) r(k) where ${matches(t, (_, i) => `(r.k::text[])[${i + 1}]`)}`;
export const emptyTable = (t: TableShape) => `delete from ${named(t)}`;
export const tableOf = (t: TableShape) => named(t);
