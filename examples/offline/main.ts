import { vector } from "@electric-sql/pglite-pgvector";
import { type LocalLiveQuery, postgres, type SyncStatus } from "kybersql/pglite";
import { embed, NEAR } from "./embed.ts";

interface Task {
  id: string;
  owner: string;
  title: string;
  done: boolean;
  shared: boolean;
}

// Both people on one page, to see them side by side. ?user=ada is hers alone, for a window of its own.
const only = new URLSearchParams(location.search).get("user");
for (const user of only ? [only] : ["ada", "bob"]) open(user);

if ("serviceWorker" in navigator) void navigator.serviceWorker.register("/sw.js");

function open(user: string) {
  const pane = (document.querySelector<HTMLTemplateElement>("#pane")!.content.cloneNode(true) as DocumentFragment).querySelector("section")!;
  const $ = <E extends HTMLElement>(name: string) => pane.querySelector<E>(`[data-${name}]`)!;
  pane.id = user;
  $("name").textContent = user;
  document.querySelector("main")!.append(pane);

  const sql = postgres("/sync", {
    user,
    headers: { "x-user": user },
    extensions: { vector },
    onStatus: status,
    onRefused: ({ message, writes }) => say(`Undone: ${writes.map((w) => `${w.kind} “${w.previous?.title ?? w.values?.title}”`).join(", ")}. ${message}.`),
    onConflict: ({ columns: { title } }) => {
      if (title) say(`Your “${title.mine}” replaced “${title.theirs}”, written while you were away.`);
    },
  });

  function status({ status, unsent, error }: SyncStatus) {
    const waiting = unsent ? `${unsent} to send` : "";
    $("status").dataset.status = status;
    $("status").textContent = status === "live" ? waiting || "Live" : ["Offline", waiting].filter(Boolean).join(", ");
    $("status").title = error?.message ?? "";
  }

  function say(text: string) {
    const p = document.createElement("p");
    p.textContent = text;
    $("notes").prepend(p);
    setTimeout(() => p.remove(), 15_000);
  }

  $<HTMLFormElement>("add").addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = e.target as HTMLFormElement;
    const title = form.title_.value.trim();
    const shared = !form.private_.checked;
    if (!title) return;
    form.reset();
    await sql`insert into tasks ${sql({ owner: user, title, shared, embedding: embed(title) })}`;
  });

  // -------------------------------------------------------------------------------------------
  // The list: in order, or nearest to what is typed first.

  let watching: LocalLiveQuery<Task[]> | undefined;
  let asked = 0;
  async function show(near: string) {
    const ask = ++asked;
    const next = await sql<Task[]>`
      select id, owner, title, done, shared from tasks
      ${near ? sql`where embedding <-> ${embed(near)} < ${NEAR} order by embedding <-> ${embed(near)}, id limit 5` : sql`order by created_at, id`}
    `.watch({ key: (t) => t.id, onValue: (tasks) => ask === asked && draw(tasks) });
    if (ask !== asked) return void next.close();
    await watching?.close();
    watching = next;
    draw(next.data);
  }

  const rows = new Map<string, HTMLLIElement>();
  function draw(tasks: Task[]) {
    for (const [id, li] of rows) if (!tasks.some((t) => t.id === id)) li.remove(), rows.delete(id);
    tasks.forEach((task, i) => {
      const li = rows.get(task.id) ?? row(task.id);
      const [done, title] = li.querySelectorAll("input") as unknown as [HTMLInputElement, HTMLInputElement];
      done.checked = task.done;
      if (document.activeElement !== title) title.value = task.title;
      li.querySelector("small")!.textContent = `${task.owner}${task.shared ? "" : ", private"}`;
      const list = $("tasks");
      if (list.children[i] !== li) list.insertBefore(li, list.children[i] ?? null);
    });
    $("empty").hidden = tasks.length > 0;
    $("empty").textContent = $<HTMLInputElement>("near").value.trim() ? "Nothing near that." : "No tasks yet.";
  }

  function row(id: string): HTMLLIElement {
    const li = (pane.querySelector("template")!.content.cloneNode(true) as DocumentFragment).querySelector("li")!;
    const [done, title] = li.querySelectorAll("input") as unknown as [HTMLInputElement, HTMLInputElement];
    done.addEventListener("change", async () => {
      await sql`update tasks set done = ${done.checked} where id = ${id}`;
    });
    title.addEventListener("change", async () => {
      const text = title.value.trim();
      if (text) await sql`update tasks set ${sql({ title: text, embedding: embed(text) })} where id = ${id}`;
    });
    title.addEventListener("keydown", (e) => e.key === "Enter" && title.blur());
    li.querySelector("button")!.addEventListener("click", async () => {
      await sql`delete from tasks where id = ${id}`;
    });
    rows.set(id, li);
    return li;
  }

  $<HTMLInputElement>("near").addEventListener("input", (e) => void show((e.target as HTMLInputElement).value.trim()));

  const network = $<HTMLInputElement>("network");
  network.addEventListener("change", () => void fetch(`/network?user=${user}&on=${network.checked}`, { method: "POST" }));
  void fetch(`/network?user=${user}&on=true`, { method: "POST" }).catch(() => {});

  void show("").catch((e: Error) => say(e.message));
}
