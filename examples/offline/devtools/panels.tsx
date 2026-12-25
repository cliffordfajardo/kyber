import type { SyncStatus } from "kybersql/pglite";
import { type ComponentType, useEffect, useState } from "react";
import { databases, Observer } from "./observer.ts";

type Result = Awaited<ReturnType<Observer["select"]>>;

/** The rows of `query`, read again after each commit on the device. However many come during a read, one more covers them. */
function useSelect(observer: Observer, query: string | undefined) {
  const [state, setState] = useState<{ query?: string; result?: Result; error?: string }>({});
  useEffect(() => {
    if (!query) return;
    let over = false;
    let reading = false;
    let stale = false;
    async function read() {
      stale = true;
      if (reading) return;
      reading = true;
      while (stale && !over) {
        stale = false;
        const next = await observer.select(query!).then((result) => ({ query, result }), (e: Error) => ({ query, error: e.message }));
        if (!over) setState(next);
      }
      reading = false;
    }
    const leave = observer.subscribe(read);
    void read();
    return () => {
      over = true;
      leave();
    };
  }, [observer, query]);
  return state.query === query ? state : {};
}

function useDatabases(): string[] {
  const [names, setNames] = useState<string[]>([]);
  useEffect(() => {
    // Web Locks say nothing when one is taken.
    const look = () => void databases().then((now) => setNames((was) => (was.join() === now.join() ? was : now)));
    look();
    const timer = setInterval(look, 1000);
    return () => clearInterval(timer);
  }, []);
  return names;
}

type Theme = "light" | "dark";
type View = ComponentType<{ observer: Observer }>;

function Panel({ theme, view }: { theme: Theme; view: View }) {
  const names = useDatabases();
  const [picked, setPicked] = useState<string>();
  const name = picked && names.includes(picked) ? picked : names[0];
  return (
    <div className="kd" style={{ colorScheme: theme }}>
      <nav>
        {names.map((n) => (
          <button key={n} aria-pressed={n === name} onClick={() => setPicked(n)} title={n}>{n.slice(n.lastIndexOf(":") + 1) || n}</button>
        ))}
      </nav>
      {/* By name, so that one person's rows never stand under another's. */}
      {name ? <Inspector key={name} name={name} view={view} /> : <p>No kybersql/pglite database is open in this browser.</p>}
    </div>
  );
}

function Inspector({ name, view: View }: { name: string; view: View }) {
  const [observer, setObserver] = useState<Observer>();
  const [status, setStatus] = useState<SyncStatus>();
  useEffect(() => {
    const observer = new Observer(name);
    observer.subscribe(() => setStatus(observer.status));
    setObserver(observer);
    return () => observer.close();
  }, [name]);
  if (!observer) return null;
  return (
    <>
      {status && <p className={status.status === "live" ? "live" : "off"} title={status.error?.message}>{status.status === "live" ? "live" : `offline (${status.status})`}, {status.unsent} unsent</p>}
      <View observer={observer} />
    </>
  );
}

const OUTBOX = "select seq, tab, kind, to_jsonb(key) as key, new, old from kybersql.changes order by id limit 200";

export function OutboxPanel({ theme }: { theme: Theme }) {
  return <Panel theme={theme} view={Outbox} />;
}

function Outbox({ observer }: { observer: Observer }) {
  const { result, error } = useSelect(observer, OUTBOX);
  if (error) return <p className="off">{error}</p>;
  if (!result) return <p>Reading…</p>;
  if (!result.rows.length) return <p>Empty: the server has everything written here.</p>;
  return (
    <table>
      <thead><tr><th>txn</th><th>write</th><th>table</th><th>key</th><th>values</th></tr></thead>
      <tbody>
        {result.rows.map((r, i) => (
          <tr key={i}>
            <td>{r.seq}</td>
            <td className={r.kind!}>{r.kind}</td>
            <td>{r.tab}</td>
            <td title={r.key!}>{(JSON.parse(r.key!) as string[]).join(", ")}</td>
            <td className="values">{changes(r.new, r.old).map(([column, was, now]) => (
              <div key={column}><b>{column}</b> {was !== undefined && <del>{was ?? "null"}</del>} {now !== undefined && <ins>{now ?? "null"}</ins>}</div>
            ))}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

type Text = string | null | undefined;
function changes(now: Text, was: Text): [column: string, was: Text, now: Text][] {
  const [n, w] = [now, was].map((x) => (x ? (JSON.parse(x) as Record<string, string | null>) : {})) as [Record<string, string | null>, Record<string, string | null>];
  return [...new Set([...Object.keys(w), ...Object.keys(n)])].map((c) => [c, w[c], n[c]]);
}

const SHOWN = 200;

const TABLES = `
  select format('%I.%I', schemaname, tablename) as name, schemaname = 'kybersql' as own
  from pg_tables where schemaname not in ('pg_catalog', 'information_schema') order by own, name`;

export function DatabasePanel({ theme }: { theme: Theme }) {
  return <Panel theme={theme} view={Database} />;
}

function Database({ observer }: { observer: Observer }) {
  const { result: tables, error: failed } = useSelect(observer, TABLES);
  const [picked, setPicked] = useState<string>();
  const table = (tables?.rows.find((t) => t.name === picked) ?? tables?.rows[0])?.name ?? undefined;
  // Quoted by the database itself, in TABLES.
  const { result, error } = useSelect(observer, table && `select * from ${table} limit ${SHOWN + 1}`);
  if (failed) return <p className="off">{failed}</p>;
  return (
    <div className="database">
      <aside>
        {tables?.rows.map((t) => (
          <button key={t.name} className={t.own === "t" ? "own" : ""} aria-pressed={t.name === table} onClick={() => setPicked(t.name!)}>{t.name}</button>
        ))}
      </aside>
      <div>
        {error && <p className="off">{error}</p>}
        {result && (
          <>
            <p>{result.rows.length > SHOWN ? `The first ${SHOWN} rows` : `${result.rows.length} rows`}</p>
            <table>
              <thead><tr>{result.columns.map((c) => <th key={c}>{c}</th>)}</tr></thead>
              <tbody>{result.rows.slice(0, SHOWN).map((r, i) => <tr key={i}>{result.columns.map((c) => <td key={c} title={r[c] ?? "null"}>{r[c] ?? <i>null</i>}</td>)}</tr>)}</tbody>
            </table>
          </>
        )}
      </div>
    </div>
  );
}
