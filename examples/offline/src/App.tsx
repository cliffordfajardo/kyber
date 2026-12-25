import { type FormEvent, useEffect, useRef, useState, useSyncExternalStore } from "react";
import { type Db, dbs } from "./db.ts";
import { embed, NEAR } from "./embed.ts";
import { useWatch } from "./useWatch.ts";

interface Task {
  id: string;
  owner: string;
  title: string;
  done: boolean;
  shared: boolean;
}

export function App() {
  return (
    <>
      <h1>Tasks</h1>
      <p>Each side is a Postgres in this browser. Turn one side's network off, change things on both, and turn it back on.</p>
      <main>
        {dbs.map((db) => (
          <Tasks key={db.user} db={db} />
        ))}
      </main>
    </>
  );
}

function Tasks({ db }: { db: Db }) {
  const { sql, user } = db;
  const notes = useSyncExternalStore(db.subscribe, db.notes);
  const [near, setNear] = useState("");
  const search = near.trim();
  const { data: tasks, error } = useWatch<Task>(
    () => sql`
      select id, owner, title, done, shared from tasks
      ${search ? sql`where embedding <-> ${embed(search)} < ${NEAR} order by embedding <-> ${embed(search)}, id limit 5` : sql`order by created_at, id`}
    `,
    [sql, search],
  );

  function add(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const form = new FormData(e.currentTarget);
    const title = String(form.get("title")).trim();
    if (!title) return;
    e.currentTarget.reset();
    db.tell(sql`insert into tasks ${sql({ owner: user, title, shared: !form.has("private"), embedding: embed(title) })}`);
  }

  return (
    <section id={user}>
      <header>
        <h2>{user}</h2>
        <Status db={db} />
        <Network user={user} />
      </header>
      <form onSubmit={add}>
        <input name="title" aria-label="New task" placeholder="New task" autoComplete="off" />
        <label><input type="checkbox" name="private" /> Private</label>
        <button>Add</button>
      </form>
      <input type="search" aria-label="Find similar" placeholder="Find by meaning, with pgvector: try “vacation”" autoComplete="off" value={near} onChange={(e) => setNear(e.target.value)} />
      <ul>{tasks?.map((task) => <Row key={task.id} db={db} task={task} />)}</ul>
      {tasks?.length === 0 && <p>{search ? "Nothing near that." : "No tasks yet."}</p>}
      <div role="log">
        {error && <p>{error.message}</p>}
        {notes.map((n) => <p key={n.id}>{n.text}</p>)}
      </div>
    </section>
  );
}

function Row({ db, task }: { db: Db; task: Task }) {
  const { sql, tell } = db;
  // The browser keeps what is being typed, so a change from elsewhere does not take it away.
  const title = useRef<HTMLInputElement>(null);
  const before = useRef("");
  useEffect(() => {
    if (document.activeElement !== title.current) title.current!.value = task.title;
  }, [task]);

  function rename(input: HTMLInputElement) {
    const text = input.value.trim();
    if (text && input.value !== before.current) tell(sql`update tasks set ${sql({ title: text, embedding: embed(text) })} where id = ${task.id}`);
    else input.value = task.title;
  }

  return (
    <li>
      <input type="checkbox" aria-label="Done" checked={task.done} onChange={() => tell(sql`update tasks set done = not done where id = ${task.id}`)} />
      <input ref={title} aria-label="Title" autoComplete="off" onFocus={(e) => (before.current = e.target.value)} onBlur={(e) => rename(e.target)} onKeyDown={(e) => e.key === "Enter" && e.currentTarget.blur()} />
      <small>{task.owner}{!task.shared && ", private"}</small>
      <button aria-label="Delete" onClick={() => tell(sql`delete from tasks where id = ${task.id}`)}>×</button>
    </li>
  );
}

function Status({ db }: { db: Db }) {
  const now = useSyncExternalStore(db.subscribe, db.status);
  if (!now) return <span role="status" data-status="">Opening</span>;
  const { status, unsent, error } = now;
  const waiting = unsent ? `${unsent} to send` : "";
  return (
    <span role="status" data-status={status} title={error?.message}>
      {status === "live" ? waiting || "Live" : ["Offline", waiting].filter(Boolean).join(", ")}
    </span>
  );
}

function Network({ user }: { user: string }) {
  const [on, setOn] = useState(true);
  useEffect(() => void fetch(`/network?user=${user}&on=${on}`, { method: "POST" }).catch(() => {}), [user, on]);
  return <label className="switch"><input type="checkbox" checked={on} onChange={(e) => setOn(e.target.checked)} /> Network</label>;
}
