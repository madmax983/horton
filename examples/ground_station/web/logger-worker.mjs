// The live logger's Worker: horton's flash is an OPFS file, its archive an
// IndexedDB store. OPFS's sync access handle (Worker-only) has synchronous
// read, write and flush, which is exactly what the module's three block
// device imports need. IndexedDB is asynchronous, and live-logger.mjs only
// awaits it between two horton calls.
//
// Messages are handled strictly one after another, so frames are recorded
// in the order they arrive and acknowledged only once durable. An ack
// covers every earlier frame, so once a frame fails none after it is
// recorded: the page restarts the logger and the device resends.

import { LiveLogger } from './live-logger.mjs';

const FLASH = 'horton-live-flash.img';
const DB = 'horton-live';
const STORE = 'tables';
const BLOCK = 4096;

let logger = null;
let handle = null;
let idb = null;
/** A frame failed. Recording a later one would leave a gap behind its ack. */
let refusing = false;

const post = (msg, transfer) => self.postMessage(msg, transfer ?? []);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function openFlash(len) {
  const root = await navigator.storage.getDirectory();
  const file = await root.getFileHandle(FLASH, { create: true });
  // The handle is exclusive. After a crash the dead Worker's handle can
  // take a moment to be released, so retry briefly.
  for (let attempt = 0; ; attempt++) {
    try {
      handle = await file.createSyncAccessHandle();
      break;
    } catch (e) {
      if (attempt >= 50) throw e;
      await sleep(100);
    }
  }
  // A new file is fresh flash: erased (0xFF), the recorder's partition size.
  const size = handle.getSize();
  if (size < len) {
    const erased = new Uint8Array(64 * BLOCK).fill(0xff);
    for (let at = size; at < len; at += erased.length) {
      handle.write(erased.subarray(0, Math.min(erased.length, len - at)), { at });
    }
    handle.flush();
  }
}

const device = {
  read(id, dst) {
    const n = handle.read(dst, { at: id * BLOCK });
    if (n < dst.length) dst.fill(0xff, n);
  },
  write(id, src) {
    const n = handle.write(src, { at: id * BLOCK });
    if (n !== src.length) throw new Error(`short write: ${n} of ${src.length} bytes`);
  },
  flush() {
    handle.flush();
  },
};

function openArchive() {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(DB, 1);
    req.onupgradeneeded = () => req.result.createObjectStore(STORE);
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

function tx(mode, fn) {
  return new Promise((resolve, reject) => {
    // 'strict': complete fires only once the data is on disk, so a table
    // is committed away from flash only after its copy is durable.
    const t = idb.transaction(STORE, mode, { durability: 'strict' });
    const result = fn(t.objectStore(STORE));
    t.oncomplete = () => resolve(result.result);
    // A failed request aborts the transaction, and only then is t.error set.
    t.onabort = () => reject(t.error ?? new Error('IndexedDB transaction aborted'));
  });
}

const archive = {
  put: (id, bytes) => tx('readwrite', (s) => s.put(bytes, id)),
  get: (id) => tx('readonly', (s) => s.get(id)),
  list: () => tx('readonly', (s) => s.getAllKeys()),
};

async function archiveBytes() {
  let bytes = 0;
  await tx('readonly', (s) => {
    const req = s.openCursor();
    req.onsuccess = () => {
      const c = req.result;
      if (!c) return;
      bytes += c.value.byteLength;
      c.continue();
    };
    return req;
  });
  return bytes;
}

async function status() {
  const s = logger.stats();
  return { ...s, archiveTables: (await archive.list()).length, archiveBytes: await archiveBytes() };
}

const handlers = {
  async start() {
    const wasm = await (await fetch('live.wasm')).arrayBuffer();
    logger = await LiveLogger.load(wasm, { device, archive, log: (msg) => post({ type: 'log', msg }) });
    // Flash first: its handle is exclusive, so only the logger that has the
    // flash opens the archive. A second tab stops here, and holds nothing
    // that could block this one's reset.
    await openFlash(logger.flashLen);
    idb = await openArchive();
    const replayed = await logger.open();
    const sum = logger.x.lv_summary();
    const boots = new Float64Array(logger.x.memory.buffer, logger.x.lv_out_ptr(), sum)[2];
    post({ type: 'ready', replayed, boots, status: await status() });
  },

  async frames({ frames }) {
    if (refusing) return; // queued before the page heard of the failure
    refusing = true; // until this whole batch is stored
    for (const f of frames) {
      await logger.record(f);
      if (logger.coldWaiting) await logger.archiveCold();
    }
    refusing = false;
    post({ type: 'ack', upTo: frames.at(-1).tick, stats: logger.stats() });
  },

  async status() {
    post({ type: 'status', status: await status() });
  },

  async window({ count }) {
    const newest = logger.stats().newestTick;
    const rows = newest === null ? [] : logger.frames(Math.max(0, newest - count + 1), Math.min(count, newest + 1), newest);
    post({ type: 'window', rows });
  },

  async verify() {
    const started = performance.now();
    const report = await logger.verifyHistory();
    post({ type: 'verified', report, ms: performance.now() - started });
  },

  async export() {
    const bytes = new Uint8Array(handle.getSize());
    handle.read(bytes, { at: 0 });
    post({ type: 'exported', bytes }, [bytes.buffer]);
  },

  async reset() {
    // Keep the flash handle until both are erased, so no other tab's logger
    // can start in between.
    idb.close();
    await new Promise((resolve, reject) => {
      const req = indexedDB.deleteDatabase(DB);
      req.onsuccess = resolve;
      req.onerror = () => reject(req.error);
      // Not a failure: the delete goes ahead once the other connection closes.
      req.onblocked = () => post({ type: 'log', msg: 'waiting for another tab to close the archive before erasing it' });
    });
    handle.truncate(0); // openFlash fills an empty file with erased flash
    handle.flush();
    handle.close();
    handle = null;
    post({ type: 'reset' });
  },
};

// Chromium's QuotaExceededError has a name and no message.
const describe = (err) => err?.message || err?.name || String(err);

let queue = Promise.resolve();
self.onmessage = (e) => {
  queue = queue
    .then(() => handlers[e.data.type](e.data))
    .catch((err) => post({ type: 'error', message: describe(err), during: e.data.type }));
};
