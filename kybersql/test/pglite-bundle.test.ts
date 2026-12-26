// What an app bundles of kybersql/pglite is what it imports: a browser loads nothing of the driver's or of Node's, PGlite only
// in the module that runs it, and an app that does not use kybersql/pglite loads none of it. It follows the imports that remain
// once types are gone, as bundle.test.ts does for the rest of kybersql, through a folder too. No database and no bundler.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

const src = new URL("../src/", import.meta.url);

/** Every module a source file reaches by an import with a value in it: kybersql's own by its path in src/, any other by its specifier. */
function reaches(file: string, seen = new Set<string>()): Set<string> {
  const code = readFileSync(new URL(file, src), "utf8");
  for (const [, names, from] of code.matchAll(/^(?:import|export)\s+(?!type\b)(?:([^;"=]*?)\sfrom\s+)?"([^"]+)";/gm)) {
    // Names in braces that are all types leave nothing.
    if (/^\{.*\}$/s.test(names ?? "") && names!.slice(1, -1).split(",").every((n) => !n.trim() || n.trim().startsWith("type "))) continue;
    const local = /^\.\.?\//.test(from!);
    const name = local ? new URL(from!, new URL(file, src)).href.slice(src.href.length) : from!;
    if (seen.has(name)) continue;
    seen.add(name);
    if (local) reaches(name, seen);
  }
  return seen;
}

test("a device's Postgres brings nothing of the driver's or of Node's, and PGlite only in the module that runs it", () => {
  const drizzle = ["drizzle-orm", "drizzle-orm/pg-core", "drizzle-orm/postgres-js/session", "drizzle-orm/version"];
  for (const [entry, own] of Object.entries({ "pglite/index.ts": [], "pglite/worker.ts": [], "pglite/react.ts": ["react"], "pglite/drizzle.ts": drizzle, "pglite/effect.ts": ["effect", "effect/reactivity", "effect/sql"], "pglite/kysely.ts": ["kysely"] })) {
    const outside = [...reaches(entry)].filter((m) => !m.endsWith(".ts"));
    // drizzle-orm/postgres-js itself imports `postgres`, which a browser cannot load.
    assert.deepEqual(outside.filter((m) => !m.startsWith("@electric-sql/pglite")).sort(), own, entry);
    for (const module of ["client.ts", "compat.ts", "live.ts", "pglite/server.ts"]) assert.ok(!reaches(entry).has(module), `${entry} reaches ${module}`);
  }
});

test("an app that does not use kybersql/pglite loads none of it", () => {
  for (const module of ["index.ts", "drizzle.ts", "kysely.ts", "effect.ts", "browser.ts", "react.ts"].flatMap((entry) => [...reaches(entry)])) assert.ok(!module.startsWith("pglite/"), `an entry reaches ${module}`);
});

test("what an app may import of each is what its docs name", async () => {
  assert.deepEqual(Object.keys(await import("../src/pglite/index.ts")).sort(), ["ConnectionError", "PostgresError", "default", "postgres"]);
  assert.deepEqual(Object.keys(await import("../src/pglite/react.ts")).sort(), ["useLive"]);
  assert.deepEqual(Object.keys(await import("../src/pglite/drizzle.ts")).sort(), ["drizzle"]);
  assert.deepEqual(Object.keys(await import("../src/pglite/effect.ts")).sort(), ["layer", "watch"]);
  assert.deepEqual(Object.keys(await import("../src/pglite/kysely.ts")).sort(), ["dialect"]);
  assert.deepEqual(Object.keys(await import("../src/pglite/server.ts")).sort(), ["inspectSync", "sharedRows", "syncTables"]);
});
