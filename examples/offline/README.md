# Offline tasks

Tasks for two people, each with a Postgres of their own in the browser that works offline and syncs with yours, with `sync()` from `kybersql` and `postgres()` from `kybersql/pglite`.

## What it shows

- One route, `sync(res, sql.as(…), ["tasks"], { user })` in `server.ts`, for reads, writes and changes as they happen.
- The same `sql` in the browser, in `src/App.tsx`: inserts, updates, deletes and `.watch()`, all on the device.
- Row-level security in both directions: Bob never receives Ada's private tasks, and a delete the policy forbids is undone and explained.
- `order by embedding <-> …` with pgvector, with no network. Search for “vacation” and it finds “Book flights to Tokyo”. `src/embed.ts` has a short list of related words where an app would run a model.
- Opening the page with no network: `sw.js` keeps the page's files, and `vite.config.ts` lists them for it.

## Run it

Start Postgres with `kyber` and `pgvector` installed, set `DATABASE_URL`, and load the schema:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
psql "$DATABASE_URL" -f setup.sql
```

Build the workspace `kybersql` package once (when running from this repository), install dependencies, add some tasks, build the page, and start the server:

```sh
nub install -C ../../kybersql && nub run -C ../../kybersql build
nub install
nub run seed
nub run build
nub run start
```

For the devtools, which show each device's tables and what waits in its outbox, leave the server running and start Vite in another terminal:

```sh
nub run dev
```

They are at the address Vite prints, and only there: a build has none. That page is another origin, with databases of its own, and has no service worker, so reload it with no network on the built page instead.

Open `http://127.0.0.1:3000`. Turn off one side's network, change things on both, and turn it back on. Or stop the server, reload the page, go on writing, and start it again.

Some searches to try, with the network on or off. None shares a word with what it finds:

| Search | Finds |
| --- | --- |
| `groceries` | Buy oat milk and bread, Order a birthday cake |
| `teeth` | Call the dentist |
| `vacation` | Book flights to Tokyo, Renew passport |
| `exercise` | Sign up for the marathon |
| `something is broken` | Fix the leaking tap |

The server takes the page's word for who is asking, so that both people fit on one page. An app reads its session there.
