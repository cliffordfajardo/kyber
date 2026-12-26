import { readFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { extname } from "node:path";
import { postgres } from "kybersql";
import { syncTables } from "kybersql/pglite/server";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to a Postgres database with kyber and pgvector installed");
const port = Number(process.env.PORT ?? 3000);
const sql = postgres(url);

const users = new Set(["ada", "bob"]);

async function handle(req: IncomingMessage, res: ServerResponse) {
  const path = new URL(req.url ?? "/", "http://localhost").pathname;

  if (path === "/api/sync") {
    // An app reads its session here. This one takes the page's word for who is asking.
    const user = String(req.headers["x-user"]);
    if (!users.has(user)) return void res.writeHead(401).end();
    if (unplugged.has(user)) return void req.socket.destroy();
    follow(user, res);
    return syncTables(res, {
      client: sql.as({ role: "offline_example_user", settings: { "app.user_id": user } }),
      user,
      tables: { tasks: { writable: ["title", "done", "shared", "embedding", "created_at"], deletable: true } },
      functions: ["touch"],
    });
  }

  if (path === "/network" && req.method === "POST") return network(req, res);
  return file(path, res);
}

// ---------------------------------------------------------------------------------------------
// The switch on the page: takes the network from one user, by hanging up on them.

const unplugged = new Set<string>();
const open = new Map<string, Set<ServerResponse>>([...users].map((u) => [u, new Set()]));

function follow(user: string, res: ServerResponse) {
  open.get(user)!.add(res);
  res.on("close", () => open.get(user)!.delete(res));
}

function network(req: IncomingMessage, res: ServerResponse) {
  const { searchParams } = new URL(req.url!, "http://localhost");
  const user = searchParams.get("user") ?? "";
  if (!users.has(user)) return void res.writeHead(400).end();
  if (searchParams.get("on") === "false") {
    unplugged.add(user);
    for (const r of open.get(user)!) r.destroy();
  } else unplugged.delete(user);
  res.writeHead(204).end();
}

// ---------------------------------------------------------------------------------------------
// What `vite build` wrote.

const types: Record<string, string> = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css", ".wasm": "application/wasm" };

async function file(path: string, res: ServerResponse) {
  const name = path === "/" ? "/index.html" : path;
  if (!/^\/(assets\/)?[\w.-]+$/.test(name)) return void res.writeHead(404).end();
  const body = await readFile(new URL(`./dist${name}`, import.meta.url)).catch(() => undefined);
  if (!body) return void res.writeHead(404).end();
  res.writeHead(200, {
    "content-type": types[extname(name)] ?? "application/octet-stream",
    "cache-control": name.startsWith("/assets/") ? "public, max-age=31536000, immutable" : "no-cache",
  });
  res.end(body);
}

const server = createServer((req, res) => {
  void handle(req, res).catch((err) => {
    console.error(err);
    if (!res.headersSent) res.writeHead(500).end("Internal error");
  });
});

server.listen(port, "127.0.0.1", () => console.log(`Tasks listening on http://127.0.0.1:${port}`));

async function shutdown() {
  server.close();
  await sql.end(); // ends every stream it serves
  server.closeAllConnections();
}

process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());
