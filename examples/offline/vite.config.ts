import { createHash } from "node:crypto";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { defineConfig, type Plugin } from "vite";

/** sw.js, told which files the build made, so that the page opens with no network. */
const serviceWorker = (): Plugin => ({
  name: "service-worker",
  apply: "build",
  closeBundle() {
    const files = ["/", ...readdirSync("dist/assets").map((f) => `/assets/${f}`)];
    const version = createHash("sha256").update(files.join() + readFileSync("dist/index.html", "utf8")).digest("hex").slice(0, 12);
    writeFileSync("dist/sw.js", `const VERSION = "${version}";\nconst FILES = ${JSON.stringify(files)};\n${readFileSync("sw.js", "utf8")}`);
  },
});

export default defineConfig({
  plugins: [serviceWorker()],
  build: { target: "esnext" },
  // kybersql/pglite runs Postgres in a module worker, and PGlite finds its files beside its own.
  worker: { format: "es" },
  // Here kybersql is a folder of this repository with a React of its own. The page has one.
  resolve: { dedupe: ["react", "react-dom"] },
  optimizeDeps: { exclude: ["kybersql", "@electric-sql/pglite", "@electric-sql/pglite-pgvector"] },
});
