// Live logger browser test, in headless Chromium with a real OPFS file and
// real IndexedDB:
//
// 1. stream frames as fast as the logger acknowledges them until tables
//    have gone to IndexedDB;
// 2. kill the logger Worker mid-stream (the page's crash button), let it
//    recover while the device resends what was unacknowledged;
// 3. crash the whole tab (chrome://crash: the renderer and the Worker die
//    mid-write), then open a new tab on the same storage and prove every
//    frame acknowledged before the crash survived, and the whole history
//    is on flash or in IndexedDB;
// 4. download flash.img and open it with the dump viewer's module;
// 5. erase everything while a second (refused) tab is open, and check the
//    logger starts fresh;
// 6. erase while another page holds the archive open, and check the page
//    waits, says so, and finishes once it is released;
// 7. run the browser out of storage mid-stream, so frames fail while the
//    logger stays alive, and prove the device resends them (issue #144).
//
//   cargo xtask wasm-build   # from the repository root, then here:
//   node live-browser-test.mjs

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { chromium as loadChromium, serve } from './serve.mjs';
import { GroundStation } from './web/ground-station.mjs';

const chromium = await loadChromium();
const server = await serve();
const browser = await chromium.launch();
const context = await browser.newContext({ acceptDownloads: true });
let checks = 0;
const ok = (cond, msg) => {
  assert.ok(cond, msg);
  checks++;
};

async function open(ctx = context) {
  const page = await ctx.newPage();
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  page.on('console', (m) => m.type() === 'error' && errors.push(m.text()));
  await page.goto(`${server.url}live.html`);
  await page.waitForFunction(() => window.liveStation?.ready, null, { timeout: 30_000 });
  return { page, errors };
}
const station = (page) => page.evaluate(() => ({ acked: window.liveStation.acked, status: window.liveStation.status }));

/** Presses Verify and resolves to the new verdict. */
async function verify(page) {
  await page.evaluate(() => document.getElementById('verify-out').replaceChildren());
  await page.click('#verify');
  await page.waitForSelector('#verify-out .status', { timeout: 60_000 });
  return page.textContent('#verify-out .status');
}

/**
 * Streams until an archive write fails for want of storage. The failed
 * frames were never acknowledged, so the logger must store nothing after
 * them, and the device must resend them once the stream starts again.
 */
async function storageRunsOut(rate) {
  const full = await browser.newContext(); // its own, empty storage
  const { page, errors } = await open(full);
  const cdp = await full.newCDPSession(page);
  const origin = new URL(server.url).origin;
  const stopped = () => page.waitForFunction(() => document.getElementById('error').textContent, null, { timeout: 60_000 });
  // The flash file is 2 MiB: this leaves no room for an archived table.
  await cdp.send('Storage.overrideQuotaForOrigin', { origin, quotaSize: 2_200_000 });
  await page.click(`[data-rate="${rate}"]`);
  await page.click('#toggle');
  await stopped();
  const error = await page.textContent('#error');
  ok(/^The logger stopped \(frames\): .*quota/i.test(error), `rate ${rate}: the error names its cause: ${error}`);

  // Batches queued behind the failed one must not be stored past it.
  let verdict = await verify(page);
  ok(/^Whole/.test(verdict), `rate ${rate}: no gap on flash after the failure: ${verdict}`);

  // Starting again with storage still full stops again, losing nothing.
  const cleared = await page.evaluate(() => {
    document.getElementById('toggle').click();
    return document.getElementById('error').textContent === '';
  });
  ok(cleared, `rate ${rate}: starting the stream restarts the logger`);
  await stopped();

  const { acked } = await station(page);
  await cdp.send('Storage.overrideQuotaForOrigin', { origin }); // the user frees space
  await page.click('#toggle');
  await page.waitForFunction((t) => window.liveStation.acked > t + 1000, acked, { timeout: 30_000 });
  ok((await page.textContent('#error')) === '', `rate ${rate}: the error clears once the logger is back`);
  await page.click('#toggle');
  verdict = await verify(page);
  console.log(`storage full at rate ${rate}: stopped at ${acked}, went on to ${(await station(page)).acked}. ${verdict}`);
  ok(/^Whole: every frame in ticks 0 to/.test(verdict), `rate ${rate}: nothing acknowledged is lost: ${verdict}`);
  ok(errors.length === 0, `no console errors: ${errors.join('; ')}`);
  await full.close();
}

try {
  // 1. Stream until at least two tables are in IndexedDB.
  let { page, errors } = await open();
  await page.click('[data-rate="0"]');
  await page.click('#toggle');
  await page.waitForFunction(() => (window.liveStation.status?.archivedTables ?? 0) >= 2, null, { timeout: 60_000 });
  let s = await station(page);
  console.log(`streamed to tick ${s.acked}; ${s.status.archivedTables} tables archived to IndexedDB`);
  ok(s.acked > 3000, 'frames were acknowledged');

  // 2. Kill the logger mid-stream; it recovers and the stream goes on.
  const beforeKill = s.acked;
  await page.click('#crash');
  await page.waitForFunction(() => window.liveStation.ready, null, { timeout: 30_000 });
  await page.waitForFunction((t) => window.liveStation.acked > t + 1000, beforeKill, { timeout: 30_000 });
  const log = await page.$$eval('#log li', (ls) => ls.map((l) => l.textContent).join('\n'));
  ok(/killed the logger mid-stream/.test(log) && /logger started \(boot 2\)/.test(log), 'the logger restarted as boot 2');
  ok(errors.length === 0, `no console errors: ${errors.join('; ')}`);

  // 3. Crash the whole tab while frames are in flight.
  s = await station(page);
  const ackedBeforeCrash = s.acked;
  const crashed = new Promise((r) => page.on('crash', r));
  await page.goto('chrome://crash').catch(() => {});
  await crashed;
  console.log(`crashed the tab mid-stream; the last acknowledged tick was ${ackedBeforeCrash}`);

  ({ page, errors } = await open());
  s = await station(page);
  console.log(`new tab: recovered to tick ${s.status.newestTick} (boot ${await page.evaluate(() => window.liveStation.boots)})`);
  ok(s.status.newestTick >= ackedBeforeCrash, `newest durable tick ${s.status.newestTick} ≥ last acknowledged ${ackedBeforeCrash}`);

  await page.click('#verify');
  await page.waitForSelector('#verify-out .status', { timeout: 60_000 });
  const verdict = await page.textContent('#verify-out');
  console.log(`verify: ${verdict.replace(/(\d) /g, '$1 ').slice(0, 160)}`);
  ok(/^Whole: every frame in ticks 0 to/.test(verdict), `history whole: ${verdict}`);
  ok(/[1-9][\d,]* only in the archive/.test(verdict), 'part of the history lives only in IndexedDB');

  // 4. The logger's flash is a recorder flash image.
  const download = page.waitForEvent('download');
  await page.click('#export');
  const file = await (await download).path();
  const gs = await GroundStation.load(await readFile(new URL('./web/ground_station.wasm', import.meta.url)));
  gs.open(new Uint8Array(await readFile(file)));
  const v = gs.verify();
  const sum = gs.summary();
  ok(v.invariants && v.badValues === 0 && v.tornFrames === 0, `the dump viewer finds the export intact: ${JSON.stringify(v)}`);
  ok(sum.newestTick >= ackedBeforeCrash, 'the export holds every acknowledged tick');
  ok(sum.boots >= 3, `every logger start was counted (${sum.boots})`);
  console.log(`dump viewer: the downloaded flash.img opens intact, newest tick ${sum.newestTick}, boot ${sum.boots}`);
  ok(errors.length === 0, `no console errors: ${errors.join('; ')}`);

  // At phone width the page still fits (the charts redraw on resize).
  await page.setViewportSize({ width: 390, height: 800 });
  const fits = await page
    .waitForFunction(() => document.documentElement.scrollWidth <= 390, null, { timeout: 5000 })
    .then(() => true, () => false);
  ok(fits, 'the live page fits a phone');

  // 5. Erase everything, with a second tab open. The logger that has the
  // flash refuses the second tab, which must not hold up the erase.
  const second = await context.newPage();
  await second.goto(`${server.url}live.html`);
  await second.waitForFunction(() => document.getElementById('error').textContent, null, { timeout: 30_000 });
  ok(await second.evaluate(() => !window.liveStation.ready), 'a second tab is refused while the first has the flash');
  page.once('dialog', (d) => d.accept());
  await page.click('#reset');
  await page.waitForFunction(() => window.liveStation.ready && window.liveStation.status?.newestTick === null, null, { timeout: 30_000 });
  s = await station(page);
  ok(s.status.archiveTables === 0, 'the archive is empty after a reset');
  await second.close();

  // 6. Something that does hold the archive open delays the erase, and the
  // page says so instead of reporting it done.
  const holder = await context.newPage();
  await holder.goto(server.url);
  await holder.evaluate(() => new Promise((resolve, reject) => {
    const req = indexedDB.open('horton-live');
    req.onsuccess = () => { window.held = req.result; resolve(); };
    req.onerror = () => reject(req.error);
  }));
  const logText = () => page.$$eval('#log li', (ls) => ls.map((l) => l.textContent).join('\n'));
  const erased = async () => (await logText()).split('erased the flash and the archive').length - 1;
  const before = await erased();
  page.once('dialog', (d) => d.accept());
  await page.click('#reset');
  await page.waitForFunction(() => /waiting for another tab/.test(document.getElementById('log').textContent), null, { timeout: 10_000 });
  ok((await erased()) === before, 'the page does not claim an erase that is still blocked');
  await holder.evaluate(() => window.held.close());
  await page.waitForFunction(() => window.liveStation.ready, null, { timeout: 30_000 });
  ok((await erased()) === before + 1, 'the erase finishes once the archive is released');
  ok(errors.length === 0, `no console errors: ${errors.join('; ')}`);

  // 7. Storage runs out mid-stream, at both kinds of rate.
  await context.close();
  for (const rate of ['500', '0']) await storageRunsOut(rate);
} finally {
  await browser.close();
  server.close();
}
console.log(`LIVE BROWSER OK: ${checks} checks`);
