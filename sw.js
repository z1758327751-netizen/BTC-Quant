const CACHE_NAME = "btc-quant-shell-v1";
const SHELL = ["./", "./index.html", "./style.css", "./app.js", "./manifest.webmanifest"];
self.addEventListener("install", event => {
  event.waitUntil((async () => {
    const cache = await caches.open(CACHE_NAME);
    await cache.addAll(SHELL);
    await self.skipWaiting();
  })());
});
self.addEventListener("activate", event => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.filter(key => key !== CACHE_NAME).map(key => caches.delete(key)));
    await self.clients.claim();
  })());
});
self.addEventListener("fetch", event => {
  const request = event.request;
  const url = new URL(request.url);
  if (request.method !== "GET" || url.origin !== self.location.origin) return;
  // Always check the network first for the app shell; cached files are offline fallback only.
  if (request.mode === "navigate" || /\.(?:html|js|css|webmanifest)$/.test(url.pathname)) {
    event.respondWith((async () => {
      const cache = await caches.open(CACHE_NAME);
      try {
        const response = await fetch(request, { cache: "no-store" });
        if (response && response.ok) {
          const key = request.mode === "navigate" ? "./index.html" : request;
          await cache.put(key, response.clone());
        }
        return response;
      } catch (error) {
        return (await cache.match(request)) || (request.mode === "navigate" ? await cache.match("./index.html") : null) || Response.error();
      }
    })());
  }
});
