import { createHash } from "node:crypto";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin, type ProxyOptions } from "vite";
import { kyberDevtools } from "./devtools/plugin.ts";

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

const api: ProxyOptions = {
  target: `http://127.0.0.1:${process.env.PORT ?? 3000}`,
  // The proxy keeps the page's side open when the server hangs up, and the page would think itself live.
  configure: (proxy) => void proxy.on("proxyRes", (from, _, to) => from.on("close", () => from.complete || to.destroy()).on("error", () => {})),
};

export default defineConfig({
  plugins: [react(), kyberDevtools(), serviceWorker()],
  // `nub run dev` serves the page and asks `nub run start` for the rest. kybersql is read from this repository.
  server: { proxy: { "/sync": api, "/network": api }, fs: { allow: ["../.."] } },
  build: { target: "esnext" },
  // kybersql/pglite runs Postgres in a module worker, and PGlite finds its files beside its own.
  worker: { format: "es" },
  optimizeDeps: { exclude: ["kybersql", "@electric-sql/pglite", "@electric-sql/pglite-pgvector"] },
});
