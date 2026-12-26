# Offline security

What `syncTables()` protects when a Postgres in the browser (`kybersql/pglite`) syncs with yours, and what it leaves to you. It is new and has had no outside security review.

## The rule

Treat everything in the browser as the user's to read and to change. They can open its database, edit it, and send your route any request they like. So the browser's own checks are there to tell your app early, and the server makes every one of them again.

A request never carries SQL. It carries rows: a table, a key, and values as text. The server writes the SQL itself, from names in Postgres's catalog, with every value a parameter.

## What you get without asking

| | By default | To change it |
|---|---|---|
| Whose rows | A table with no row-level security is refused | `where`, or `public: true` |
| A `client` that goes past a table's policies | Refused | Give it `sql.as({ role, settings })` |
| Changing a column | Refused | `writable: ["title", "done"]` |
| Adding a row | Refused | `writable`. A request that fills any other column is refused, except a key column that a default makes up |
| Deleting a row | Refused | `deletable: true` |
| A column added next year | Readable if the role may read it, never writable | `columns` lists what is sent |
| Your functions, views and triggers | Not sent | `functions`, and views by name in `tables` |
| An index, check or default that speaks of a column not sent | Not sent | |
| A `security definer` function | Cannot be sent | |
| Ids from a sequence | Only those handed to that device, each once | List the key in `writable` |

## A route

```ts
// server code
import { postgres } from "kybersql";
import { syncTables } from "kybersql/pglite/server";
import { session } from "./session.ts";                                // yours

const sql = postgres(process.env.DATABASE_URL!);

async function handler(req: Request) {
  const { userId, expiresAt } = await session(req);
  return syncTables(req, {
    client: sql.as({ role: "authenticated", settings: { "app.user_id": userId } }),
    user: userId,
    expiresAt,
    tables: {
      todos: { writable: ["title", "done"], deletable: true },         // its policies say whose
      bookmarks: { where: sql`owner = ${userId}`, writable: ["owner", "title"] },
      prices: { public: true },
    },
  });
}
export { handler as GET, handler as POST };
```

## Two tests worth having

`inspectSync()` says what a browser is sent and may write. In a snapshot test, a migration that changes it shows up in review. `sharedRows()` returns the rows two users are both sent, those of public tables aside.

```ts
// test code
import assert from "node:assert/strict";
import { test } from "node:test";
import { inspectSync, sharedRows } from "kybersql/pglite/server";
import { syncFor } from "../src/sync.ts";                              // yours: (userId) => ({ client, tables, functions })

test("what a browser is sent", async (t) => {
  t.assert.snapshot(await inspectSync(syncFor("user_8c1f2e9a")));
});

test("no two users are sent one row", async () => {
  assert.deepEqual(await sharedRows(syncFor("user_8c1f2e9a"), syncFor("user_b72d04c1")), []);
});
```

Fill the test database with rows of both users first. An empty one passes whatever your policies say.

## What is left to you

- **Who is asking.** `user` and `client` come from your session, checked on every request. A stream ends after 15 minutes at most and the browser asks again, so your route hears again who it is. Pass `expiresAt` to end it sooner.
- **Policies and conditions that are right.** A `where` that names the wrong rows sends the wrong rows. `sharedRows()` finds such rows where they are read. It says nothing of who may write them.
- **What policies let a user write.** On a table with row-level security, a `where` only picks which rows to send. A user can still write any row its policies allow, sent or not. On a table without it, the `where` holds for writes too.
- **Columns the user should not read.** With no `columns`, a device is sent every column its role may select. Use column grants or `columns` for what users should not see, `is_admin` or an internal note.
- **Values that are wrong but allowed.** A user may write anything your checks, policies and triggers accept into a writable column. A price the browser worked out is one the user can make up.
- **Your triggers and cascades on the server.** They run as they do for any write. One that is `security definer` can change rows the user may not.
- **Rate limits and cross-origin rules.** A request takes at most 16 MB and 1,000 writes, and the server remembers a user's 1,000 newest devices. How often one may ask is your route's to limit.
- **Signing out.** `sql.forget()` deletes the device's database. Until then the rows stay in the browser, unencrypted, for whoever has the machine.

## What it does not hide

- A row taken from a user goes from their device when it next connects. Nobody can take back what was read before.
- A unique value or a foreign key tells a user that a row exists which they cannot see, as it does in any Postgres app.
- An error your own function raises with `raise exception` is shown to the user as it is. Other errors are shown by their kind, without Postgres's words.
- Ids from a sequence say about how many there are. `uuid` keys do not.
