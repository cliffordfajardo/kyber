import type { Plugin } from "vite";

/** Puts the devtools on the page beside the app, while developing only: the app imports none of it, and a build has none. */
export const kyberDevtools = (): Plugin => ({
  name: "kyber-devtools",
  apply: "serve",
  transformIndexHtml: () => [{ tag: "script", attrs: { type: "module", src: "/devtools/mount.tsx" }, injectTo: "body" }],
});
