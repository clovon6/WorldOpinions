/* World Opinions service worker.
 * Stores pending submissions in IndexedDB and retries them with Background Sync
 * where the browser supports it. HTTPS is required in production.
 */
const OUTBOX_DB = "worldOpinionsOutbox";
const OUTBOX_STORE = "pending";
const ENDPOINT = "https://script.google.com/macros/s/AKfycbxWPzN-vBHdHvYgvLiqE3hUyewF7s1uATDGb34DpdYBSnpO8zJwOKejYaCkw_qPqeqadA/exec";
const SYNC_TAG = "world-opinions-outbox";
let activeFlush = null;

self.addEventListener("install", event => {
  event.waitUntil(self.skipWaiting());
});

self.addEventListener("activate", event => {
  event.waitUntil(self.clients.claim());
});

function openDb() {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(OUTBOX_DB, 1);
    request.onupgradeneeded = () => {
      if (!request.result.objectStoreNames.contains(OUTBOX_STORE)) {
        request.result.createObjectStore(OUTBOX_STORE, { keyPath: "submissionId" });
      }
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

async function getPending() {
  const db = await openDb();
  const rows = await new Promise((resolve, reject) => {
    const tx = db.transaction(OUTBOX_STORE, "readonly");
    const req = tx.objectStore(OUTBOX_STORE).getAll();
    req.onsuccess = () => resolve(req.result || []);
    req.onerror = () => reject(req.error);
  });
  db.close();
  return rows.sort((a, b) => a.createdAt - b.createdAt);
}

async function removePending(ids) {
  if (!ids.length) return;
  const db = await openDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction(OUTBOX_STORE, "readwrite");
    const store = tx.objectStore(OUTBOX_STORE);
    ids.forEach(id => store.delete(id));
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error);
    tx.onabort = () => reject(tx.error);
  });
  db.close();
}

async function flushOutbox() {
  if (activeFlush) return activeFlush;
  activeFlush = flushOutboxInternal();
  try { return await activeFlush; }
  finally { activeFlush = null; }
}

async function flushOutboxInternal() {
  if (!self.navigator.onLine) throw new Error("Offline");
  while (true) {
    const pending = await getPending();
    if (!pending.length) return;
    const batch = pending.slice(0, 50);
    // Apps Script's ContentService response is cross-origin opaque here.
    // A resolved fetch means the browser completed the request, not that
    // the response body can be inspected. Server-side IDs prevent duplicates.
    await fetch(ENDPOINT, {
      method: "POST",
      mode: "no-cors",
      headers: { "Content-Type": "text/plain;charset=utf-8" },
      body: JSON.stringify({ batch }),
      keepalive: true
    });
    await removePending(batch.map(item => item.submissionId));
  }
}

self.addEventListener("sync", event => {
  if (event.tag === SYNC_TAG) event.waitUntil(flushOutbox());
});

self.addEventListener("message", event => {
  if (event.data && event.data.type === "FLUSH_OUTBOX") {
    event.waitUntil(flushOutbox().catch(() => {}));
  }
});
