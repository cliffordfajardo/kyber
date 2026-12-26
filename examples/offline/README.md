# Offline tasks

Tasks for two people, each with a Postgres of their own in the browser that works offline and syncs with yours, with `syncTables()` from `kybersql/pglite/server` and `postgres()` from `kybersql/pglite`.

## What it shows

- One route in `server.ts`, `syncTables()`, for reads, writes and changes as they happen. It names what a user may write: a task's `title`, `done`, `shared`, `embedding` and `created_at`, and never its `owner`.
- The same `sql` in the browser, in `main.tsx`: inserts, updates, deletes and live queries, all in the browser.
- Live queries in React, with `useLive()` from `kybersql/pglite/react`.
- Row-level security in both directions: Bob never receives Ada's private tasks, and a delete the policy forbids is undone and explained.
- `order by embedding <-> …` with pgvector, with no network. `embed.ts` counts letters where an app would run a model.
- The app's own trigger, `touch` in `setup.sql`, setting `updated_at` in the browser with no network, and again on the server. The route names it in `functions`.
- Opening the page with no network: `sw.js` keeps the page's files, and `vite.config.ts` lists them for it.

## Run it

Start Postgres with `kyber` and `pgvector` installed, set `DATABASE_URL`, and load the schema:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
psql "$DATABASE_URL" -f setup.sql
```

Build the workspace `kybersql` package once (when running from this repository), install dependencies, build the page, and start the server:

```sh
nub install -C ../../kybersql && nub run -C ../../kybersql build
nub install
nub run build
nub run start
```

Open `http://127.0.0.1:3000`. Turn off one side's network, change things on both, and turn it back on. Or stop the server, reload the page, go on writing, and start it again.

The server takes the page's word for who is asking, so that both people fit on one page. An app reads its session there.
