import { vector } from "@electric-sql/pglite-pgvector";
import { type PgliteSql, postgres, type Sql, type SyncStatus } from "kybersql/pglite";
import { useLive } from "kybersql/pglite/react";
import { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { embed } from "./embed.ts";

interface Task {
  id: string;
  owner: string;
  title: string;
  done: boolean;
  shared: boolean;
}

// Both people on one page, to see them side by side. ?user=ada is hers alone, for a window of its own.
function App() {
  const only = new URLSearchParams(location.search).get("user");
  return (
    <>
      <h1>Tasks</h1>
      <p>Each side is a Postgres in this browser. Turn one side's network off, change things on both, and turn it back on.</p>
      <main>{(only ? [only] : ["ada", "bob"]).map((user) => <Person key={user} user={user} />)}</main>
    </>
  );
}

function Person({ user }: { user: string }) {
  const [sql, setSql] = useState<PgliteSql>();
  const [status, setStatus] = useState<SyncStatus>();
  const [notes, setNotes] = useState<string[]>([]);
  const [near, setNear] = useState("");

  useEffect(() => {
    const say = (note: string) => setNotes((notes) => [note, ...notes].slice(0, 3));
    const sql = postgres("/api/sync", {
      pglite: {
        user,
        headers: { "x-user": user },
        extensions: { vector },
        onStatus: setStatus,
        onRefused: ({ message, writes }) => say(`Undone: ${writes.map((w) => `${w.kind} “${w.previous?.title ?? w.values?.title}”`).join(", ")}. ${message}.`),
        onConflict: ({ columns: { title } }) => title && say(`Your “${title.mine}” replaced “${title.theirs}”, written while you were away.`),
      },
    });
    setSql(() => sql); // `sql` is a function, which setState would call
    return () => void sql.end();
  }, [user]);

  return (
    <section id={user}>
      <header>
        <h2>{user}</h2>
        <Status status={status} />
        <NetworkSwitch user={user} />
      </header>
      {sql && <AddTask sql={sql} />}
      <input className="near" type="search" aria-label="Find similar" placeholder="Find similar, with pgvector" value={near} onChange={(e) => setNear(e.target.value)} />
      {sql && <Tasks sql={sql} near={near.trim()} />}
      <div className="notes" role="log">{notes.map((note, i) => <p key={notes.length - i}>{note}</p>)}</div>
    </section>
  );
}

function Tasks({ sql, near }: { sql: Sql; near: string }) {
  const { data, error } = useLive(sql<Task[]>`
    select id, owner, title, done, shared from tasks
    ${near ? sql`order by embedding <-> ${embed(near)}, id limit 5` : sql`order by created_at, id`}
  `);
  // Each search is a query of its own: the last one's rows stay up until its first result.
  const last = useRef(data);
  if (data) last.current = data;
  const tasks = last.current;

  if (error) return <p>{String(error)}</p>;
  if (!tasks) return <p className="soft">Loading…</p>;
  if (!tasks.length) return <p className="soft">No tasks yet.</p>;
  return <ul>{tasks.map((task) => <TaskRow key={task.id} sql={sql} task={task} />)}</ul>;
}

function TaskRow({ sql, task: { id, owner, title, done, shared } }: { sql: Sql; task: Task }) {
  const rename = (title: string) => sql`update tasks set ${sql({ title, embedding: embed(title) })} where id = ${id}`.execute();
  return (
    <li>
      <input type="checkbox" aria-label="Done" checked={done} onChange={() => sql`update tasks set done = ${!done} where id = ${id}`.execute()} />
      <Title title={title} onSave={rename} />
      <small>{owner}{!shared && ", private"}</small>
      <button aria-label="Delete" onClick={() => sql`delete from tasks where id = ${id}`.execute()}>×</button>
    </li>
  );
}

function AddTask({ sql }: { sql: Sql }) {
  async function add(form: FormData) {
    const title = String(form.get("title")).trim();
    if (title) await sql`insert into tasks ${sql({ title, shared: !form.get("private"), embedding: embed(title) })}`;
  }
  return (
    <form action={add}>
      <input name="title" aria-label="New task" placeholder="New task" autoComplete="off" />
      <label><input type="checkbox" name="private" /> Private</label>
      <button>Add</button>
    </form>
  );
}

/** Saved on leaving it. What is being typed stays, whatever arrives meanwhile. */
function Title({ title, onSave }: { title: string; onSave: (title: string) => void }) {
  const input = useRef<HTMLInputElement>(null);
  const [draft, setDraft] = useState<string>();
  useEffect(() => {
    if (document.activeElement !== input.current) setDraft(undefined);
  }, [title]);

  function save() {
    const text = draft?.trim();
    if (text && text !== title) onSave(text);
    else setDraft(undefined);
  }
  return <input ref={input} aria-label="Title" autoComplete="off" value={draft ?? title} onChange={(e) => setDraft(e.target.value)} onBlur={save} onKeyDown={(e) => e.key === "Enter" && e.currentTarget.blur()} />;
}

function Status({ status: sync }: { status: SyncStatus | undefined }) {
  if (!sync) return <span className="status" role="status">Opening</span>;
  const { status, unsent, error } = sync;
  const waiting = unsent ? `${unsent} to send` : "";
  const text = status === "live" ? waiting || "Live" : ["Offline", waiting].filter(Boolean).join(", ");
  return <span className={`status ${status}`} role="status" title={error?.message}>{text}</span>;
}

/** Has the server hang up on this person, so that one can be offline while the other is not. */
function NetworkSwitch({ user }: { user: string }) {
  const [on, setOn] = useState(true);
  useEffect(() => {
    fetch(`/network?user=${user}&on=${on}`, { method: "POST" }).catch(() => {});
  }, [user, on]);
  return <label className="switch"><input type="checkbox" checked={on} onChange={() => setOn(!on)} /> Network</label>;
}

createRoot(document.querySelector("#root")!).render(<App />);

if ("serviceWorker" in navigator) void navigator.serviceWorker.register("/sw.js");
