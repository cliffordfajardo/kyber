// The page and Postgres itself, kept by the browser. The rows are not here: they are in the Postgres.
// A new build waits until every tab of the last one has closed, since those still load its files.
self.addEventListener("install", (e) => {
  e.waitUntil(caches.open(VERSION).then((cache) => cache.addAll(FILES)));
});

self.addEventListener("activate", (e) => {
  const old = async () => Promise.all((await caches.keys()).filter((k) => k !== VERSION).map((k) => caches.delete(k)));
  e.waitUntil(Promise.all([old(), self.clients.claim()]));
});

self.addEventListener("fetch", (e) => {
  const { origin, pathname } = new URL(e.request.url);
  if (origin === location.origin && FILES.includes(pathname)) e.respondWith(caches.match(pathname).then((kept) => kept ?? fetch(e.request)));
});
