// The worker of the tab that was elected to run the device's Postgres (pglite-tabs.ts).
import type { Extension } from "@electric-sql/pglite";
import { Engine, type EngineEvent } from "./pglite-engine.ts";
import { deferred } from "./pglite-sql.ts";
import { type Call, type FromTab, type FromWorker, lockOf, type Message, type Reply, type Started, wired } from "./pglite-tabs.ts";

const page = globalThis as unknown as { onmessage: ((e: Message<FromTab>) => void) | null; postMessage(message: FromWorker): void };
const asked = new Map<number, { resolve(values: Record<string, string>): void; reject(e: Error): void }>();
let requests = 0;
let close: (() => Promise<void>) | undefined;

page.onmessage = ({ data }) => {
  if ("start" in data) void start(data.start).catch((e) => page.postMessage({ failed: String((e as Error)?.message ?? e) }));
  else if ("close" in data) void (close?.() ?? Promise.resolve()).finally(() => page.postMessage({ closed: true }));
  else {
    const waiting = asked.get(data.headers);
    asked.delete(data.headers);
    if (data.values) waiting?.resolve(data.values);
    else waiting?.reject(new Error(data.error));
  }
};

async function start({ name, extensions, ...options }: Started): Promise<void> {
  const channel = new BroadcastChannel(lockOf(name));
  const send = (reply: Reply) => channel.postMessage(reply);
  const leader = crypto.randomUUID();
  const over = deferred<void>();
  let closing = false;
  // The last tab's worker may outlive its page by a moment: until it has let go, the database is its own.
  await new Promise<void>((held) => void navigator.locks.request(lockOf(name, "database"), () => (held(), over.promise)));

  const engine = new Engine(
    {
      ...options,
      extensions: Object.fromEntries(
        extensions.map(({ key, name, bundle }): [string, Extension] => [key, { name, setup: async (_pg, emscriptenOpts) => ({ emscriptenOpts, bundlePath: new URL(bundle) }) }]),
      ),
      headers: () =>
        new Promise((resolve, reject) => {
          asked.set(++requests, { resolve, reject });
          page.postMessage({ headers: requests });
        }),
    },
    // What it says of its own closing is no news to the other tabs: the next worker says how things are.
    (emitted: EngineEvent) => closing || send({ emitted }),
  );
  const tabs = new Set<string>();
  channel.onmessage = async (e) => {
    const { data } = e as Message<Call | Reply>;
    if (!("op" in data)) return;
    const { from, id, op, args } = data;
    if (!tabs.has(from)) {
      tabs.add(from);
      void navigator.locks.request(lockOf(name, from), () => (tabs.delete(from), engine.gone(from)));
    }
    // A tab that has just opened asks who leads.
    if (id === 0) return send({ leader });
    if (data.to !== leader || closing) return;
    send({ to: from, id, taken: true });
    try {
      send({ to: from, id, value: await engine.run(op, args, from) });
    } catch (e) {
      // It had not begun when this worker was told to close, so the next can run it.
      if (closing && (e as { code?: unknown }).code === "CONNECTION_ENDED") send({ to: from, id, taken: false });
      else send({ to: from, id, error: wired(e) });
    }
  };
  close = async () => {
    closing = true;
    await engine.close();
    channel.close();
    over.resolve();
  };
  send({ leader });
}
