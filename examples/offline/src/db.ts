import { vector } from "@electric-sql/pglite-pgvector";
import { postgres, type Sql, type SyncStatus } from "kybersql/pglite";

export interface Note {
  id: number;
  text: string;
}

/** One person's Postgres in this browser, with what it says of itself as a store React can read. */
export interface Db {
  user: string;
  sql: Sql;
  subscribe(changed: () => void): () => void;
  /** None until the database has opened. */
  status(): SyncStatus | undefined;
  notes(): readonly Note[];
  /** Runs a write, and says so if this device refuses it. */
  tell(write: PromiseLike<unknown>): void;
}

function open(user: string): Db {
  const listeners = new Set<() => void>();
  let status: SyncStatus | undefined;
  let notes: readonly Note[] = [];
  let last = 0;
  const changed = () => listeners.forEach((f) => f());

  function say(text: string) {
    const note = { id: ++last, text };
    notes = [note, ...notes];
    changed();
    setTimeout(() => {
      notes = notes.filter((n) => n !== note);
      changed();
    }, 15_000);
  }

  const sql = postgres("/sync", {
    user,
    headers: { "x-user": user },
    extensions: { vector },
    onStatus: (next) => {
      status = next;
      changed();
    },
    onRefused: ({ message, writes }) => say(`Undone: ${writes.map((w) => `${w.kind} “${w.previous?.title ?? w.values?.title}”`).join(", ")}. ${message}.`),
    onConflict: ({ columns: { title } }) => {
      if (title) say(`Your “${title.mine}” replaced “${title.theirs}”, written while you were away.`);
    },
  });

  return {
    user,
    sql,
    subscribe(f) {
      listeners.add(f);
      return () => void listeners.delete(f);
    },
    status: () => status,
    notes: () => notes,
    tell: (write) => void write.then(undefined, (e: Error) => say(e.message)),
  };
}

// Both people on one page, to see them side by side. ?user=ada is hers alone, for a window of its own.
const only = new URLSearchParams(location.search).get("user");

// Opened once for the page and not by a component, which React may mount twice.
export const dbs = (only ? [only] : ["ada", "bob"]).map(open);

// An edit to this file makes new clients, so the page starts over rather than keep both.
if (import.meta.hot) import.meta.hot.accept(() => location.reload());
