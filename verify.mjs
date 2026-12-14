import fs from 'node:fs';
import path from 'node:path';
import { fork } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { DatabaseSync, backup } from 'node:sqlite';

const DATA_DIR = path.resolve(process.env.SQLITE_DATA_DIR || '/tmp/sqlite-lab');

function ensureCleanDir() {
  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

function summarize(latencies) {
  const sorted = [...latencies].sort((a, b) => a - b);
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  return {
    count: sorted.length,
    avgMs: Number((sum / (sorted.length || 1)).toFixed(2)),
    p50Ms: Number(percentile(sorted, 50).toFixed(2)),
    p95Ms: Number(percentile(sorted, 95).toFixed(2)),
    maxMs: Number((sorted[sorted.length - 1] || 0).toFixed(2)),
  };
}

function seedTickets(dbPath, count, { wal = true, syncMode = 'NORMAL' } = {}) {
  const db = new DatabaseSync(dbPath, { timeout: 5000 });
  if (wal) {
    db.exec('PRAGMA journal_mode = WAL;');
  }
  db.exec(`PRAGMA synchronous = ${syncMode};`);
  db.exec(`
    CREATE TABLE IF NOT EXISTS tickets (
      id INTEGER PRIMARY KEY,
      dept_id INTEGER NOT NULL,
      status TEXT NOT NULL,
      updated_count INTEGER NOT NULL DEFAULT 0,
      payload TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_tickets_dept_status ON tickets(dept_id, status);
  `);
  const insert = db.prepare(
    'INSERT INTO tickets (id, dept_id, status, updated_count, payload) VALUES (?, ?, ?, 0, ?)'
  );
  db.exec('BEGIN IMMEDIATE');
  for (let i = 1; i <= count; i++) {
    insert.run(i, (i % 20) + 1, i % 3 === 0 ? 'closed' : 'open', `ticket-body-${i}`);
  }
  db.exec('COMMIT');
  db.close();
}

function spawnReadyWorker(cfg) {
  return new Promise((resolve, reject) => {
    const child = fork(new URL(import.meta.url), ['--worker'], {
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    });
    let doneResolve;
    const donePromise = new Promise((res) => {
      doneResolve = res;
    });
    child.on('message', (msg) => {
      if (msg && msg.type === 'ready') {
        resolve({
          start: () => child.send({ type: 'go' }),
          done: donePromise,
        });
      } else if (msg && msg.type === 'result') {
        doneResolve(msg);
      }
    });
    child.on('error', reject);
    child.on('exit', (code, signal) => {
      if (code !== 0) reject(new Error(`Worker exited with code=${code} signal=${signal}`));
    });
    child.send({ type: 'init', cfg });
  });
}

async function workerMain() {
  const initMsg = await new Promise((resolve) => process.once('message', resolve));
  const cfg = initMsg.cfg;

  const db = new DatabaseSync(cfg.dbPath, { timeout: cfg.timeout });
  let startupBusyErrors = 0;

  if (cfg.syncMode) {
    try {
      db.exec(`PRAGMA synchronous = ${cfg.syncMode};`);
    } catch (err) {
      if (String(err.message || err).includes('database is locked')) {
        startupBusyErrors++;
      } else {
        throw err;
      }
    }
  }

  let selectStmt;
  let updateStmt;
  for (let attempt = 0; attempt < 20; attempt++) {
    try {
      selectStmt = db.prepare(
        'SELECT id, status, updated_count FROM tickets WHERE dept_id = ? AND status = ? ORDER BY id DESC LIMIT 20'
      );
      updateStmt = db.prepare(
        'UPDATE tickets SET updated_count = updated_count + 1 WHERE id = ?'
      );
      break;
    } catch (err) {
      if (String(err.message || err).includes('database is locked')) {
        startupBusyErrors++;
        await new Promise((r) => setTimeout(r, 10));
      } else {
        throw err;
      }
    }
  }

  process.send({ type: 'ready' });
  await new Promise((resolve) => process.once('message', resolve));

  const readLat = [];
  const writeLat = [];
  let busyErrors = 0;
  let otherErrors = 0;
  let readsOk = 0;
  let writesOk = 0;

  const t0 = performance.now();
  for (let i = 0; i < cfg.ops; i++) {
    const isWrite = cfg.writeRatio >= 1 ? true : (i % Math.round(1 / cfg.writeRatio)) === 0;
    const opStart = performance.now();
    try {
      if (isWrite) {
        const targetId = ((cfg.workerId * 97 + i) % cfg.rowCount) + 1;
        if (cfg.useBeginImmediate) {
          db.exec('BEGIN IMMEDIATE');
          updateStmt.run(targetId);
          db.exec('COMMIT');
        } else if (cfg.useDeferredTx) {
          db.exec('BEGIN');
          selectStmt.all((targetId % 20) + 1, 'open');
          updateStmt.run(targetId);
          db.exec('COMMIT');
        } else {
          updateStmt.run(targetId);
        }
        writesOk++;
        writeLat.push(performance.now() - opStart);
      } else {
        const dept = ((cfg.workerId + i) % 20) + 1;
        selectStmt.all(dept, 'open');
        readsOk++;
        readLat.push(performance.now() - opStart);
      }
    } catch (err) {
      try {
        db.exec('ROLLBACK');
      } catch {
        // ignore rollback error when no tx active
      }
      if (String(err.message || err).includes('database is locked') || err.code === 'ERR_SQLITE_ERROR') {
        busyErrors++;
      } else {
        otherErrors++;
      }
    }
  }
  const elapsedMs = performance.now() - t0;
  db.close();
  process.send({
    type: 'result',
    readsOk,
    writesOk,
    busyErrors,
    startupBusyErrors,
    otherErrors,
    readLat,
    writeLat,
    elapsedMs,
  });
}

async function runConcurrentTest(name, opts) {
  const dbPath = path.join(DATA_DIR, `${name}.db`);
  const rowCount = 10000;
  seedTickets(dbPath, rowCount, { wal: opts.wal, syncMode: opts.syncMode });

  // Keep a parent connection open if requested so WAL recovery isn't raced at worker startup
  const keeper = opts.keepParentOpen
    ? new DatabaseSync(dbPath, { timeout: 5000 })
    : null;
  if (keeper) {
    keeper.prepare('SELECT 1').get();
  }

  const workers = await Promise.all(
    Array.from({ length: opts.workers }, (_, w) =>
      spawnReadyWorker({
        dbPath,
        workerId: w,
        ops: opts.opsPerWorker,
        rowCount,
        wal: opts.wal,
        timeout: opts.timeout,
        syncMode: opts.syncMode,
        writeRatio: opts.writeRatio,
        useBeginImmediate: opts.useBeginImmediate,
        useDeferredTx: opts.useDeferredTx,
      })
    )
  );

  const start = performance.now();
  for (const w of workers) w.start();
  const results = await Promise.all(workers.map((w) => w.done));
  const wallMs = performance.now() - start;

  if (keeper) keeper.close();

  const allReadLat = results.flatMap((r) => r.readLat);
  const allWriteLat = results.flatMap((r) => r.writeLat);
  const readsOk = results.reduce((s, r) => s + r.readsOk, 0);
  const writesOk = results.reduce((s, r) => s + r.writesOk, 0);
  const busyErrors = results.reduce((s, r) => s + r.busyErrors, 0);
  const startupBusyErrors = results.reduce((s, r) => s + (r.startupBusyErrors || 0), 0);
  const otherErrors = results.reduce((s, r) => s + r.otherErrors, 0);
  const totalOps = opts.workers * opts.opsPerWorker;

  return {
    name,
    workers: opts.workers,
    totalOps,
    readsOk,
    writesOk,
    busyErrors,
    startupBusyErrors,
    otherErrors,
    errorRatePct: Number(((busyErrors / totalOps) * 100).toFixed(2)),
    wallMs: Number(wallMs.toFixed(1)),
    opsPerSec: Math.round(((readsOk + writesOk) / wallMs) * 1000),
    readLatency: summarize(allReadLat),
    writeLatency: summarize(allWriteLat),
  };
}

function testDeferredVsImmediatePitfall() {
  const dbPath = path.join(DATA_DIR, 'pitfall_deferred.db');
  seedTickets(dbPath, 100, { wal: true, syncMode: 'NORMAL' });

  const db1 = new DatabaseSync(dbPath, { timeout: 5000 });
  const db2 = new DatabaseSync(dbPath, { timeout: 5000 });

  let deferredError = null;
  let deferredElapsedMs = 0;
  const t0 = performance.now();
  try {
    db1.exec('BEGIN');
    db2.exec('BEGIN');
    db1.prepare('SELECT id FROM tickets WHERE id = 1').get();
    db2.prepare('SELECT id FROM tickets WHERE id = 2').get();
    db1.prepare('UPDATE tickets SET updated_count = updated_count + 1 WHERE id = 1').run();
    db2.prepare('UPDATE tickets SET updated_count = updated_count + 1 WHERE id = 2').run();
    db1.exec('COMMIT');
    db2.exec('COMMIT');
  } catch (err) {
    deferredElapsedMs = Number((performance.now() - t0).toFixed(2));
    deferredError = err.message;
    try { db1.exec('ROLLBACK'); } catch {}
    try { db2.exec('ROLLBACK'); } catch {}
  }
  db1.close();
  db2.close();

  return {
    deferredError,
    deferredElapsedMs,
    note: 'Aborts immediately despite timeout=5000ms because DEFERRED read snapshot cannot upgrade after another writer committed.',
  };
}

function testBulkInsertAnd100kRead() {
  const dbPath = path.join(DATA_DIR, 'bulk_100k.db');
  const db = new DatabaseSync(dbPath, { timeout: 5000 });
  db.exec('PRAGMA journal_mode = WAL;');
  db.exec('PRAGMA synchronous = NORMAL;');
  db.exec(`
    CREATE TABLE items (
      id INTEGER PRIMARY KEY,
      dept_id INTEGER NOT NULL,
      status TEXT NOT NULL,
      body TEXT NOT NULL
    );
    CREATE INDEX idx_items_dept_status ON items(dept_id, status);
  `);
  const ins = db.prepare('INSERT INTO items (id, dept_id, status, body) VALUES (?, ?, ?, ?)');

  // 1) 10,000 rows autocommit (no explicit transaction)
  const autoStart = performance.now();
  for (let i = 1; i <= 10000; i++) {
    ins.run(i, (i % 20) + 1, i % 3 === 0 ? 'closed' : 'open', `row-${i}`);
  }
  const autoMs = performance.now() - autoStart;

  // 2) 100,000 rows in a single BEGIN IMMEDIATE ... COMMIT
  const txStart = performance.now();
  db.exec('BEGIN IMMEDIATE');
  for (let i = 10001; i <= 110000; i++) {
    ins.run(i, (i % 20) + 1, i % 3 === 0 ? 'closed' : 'open', `row-${i}`);
  }
  db.exec('COMMIT');
  const txMs = performance.now() - txStart;

  // 3) Indexed query latency on 110,000 rows (1,000 iterations)
  const sel = db.prepare(
    'SELECT id, status, body FROM items WHERE dept_id = ? AND status = ? ORDER BY id DESC LIMIT 20'
  );
  const readLat = [];
  for (let i = 0; i < 1000; i++) {
    const s = performance.now();
    sel.all((i % 20) + 1, 'open');
    readLat.push(performance.now() - s);
  }

  db.close();
  return {
    autocommit10kRowsMs: Number(autoMs.toFixed(1)),
    autocommitRowsPerSec: Math.round((10000 / autoMs) * 1000),
    singleTx100kRowsMs: Number(txMs.toFixed(1)),
    singleTxRowsPerSec: Math.round((100000 / txMs) * 1000),
    indexedRead110k: summarize(readLat),
  };
}

async function testOnlineBackup() {
  const srcPath = path.join(DATA_DIR, 'backup_src.db');
  const dstPath = path.join(DATA_DIR, 'backup_dst.db');
  seedTickets(srcPath, 100000, { wal: true, syncMode: 'NORMAL' });
  const srcDb = new DatabaseSync(srcPath, { timeout: 5000 });
  const t0 = performance.now();
  const pagesCopied = await backup(srcDb, dstPath);
  const backupMs = Number((performance.now() - t0).toFixed(1));
  srcDb.close();

  const dstDb = new DatabaseSync(dstPath, { timeout: 5000 });
  const countRow = dstDb.prepare('SELECT COUNT(*) AS cnt FROM tickets').get();
  dstDb.close();
  return { pagesCopied, backupMs, verifiedRows: Number(countRow.cnt) };
}

async function main() {
  if (process.argv.includes('--worker')) {
    await workerMain();
    return;
  }

  ensureCleanDir();

  const metaDb = new DatabaseSync(':memory:');
  const sqliteVersion = metaDb.prepare('SELECT sqlite_version() AS v').get().v;
  metaDb.close();

  // 1. Mixed workload (4 workers, 1,000 ops each = 4,000 ops, 80% read / 20% write)
  const mixedDefault = await runConcurrentTest('mixed_default', {
    workers: 4,
    opsPerWorker: 1000,
    wal: false,
    timeout: 0,
    syncMode: 'FULL',
    writeRatio: 0.2,
    useBeginImmediate: false,
    useDeferredTx: false,
    keepParentOpen: false,
  });

  const mixedWalNoTimeout = await runConcurrentTest('mixed_wal_no_timeout', {
    workers: 4,
    opsPerWorker: 1000,
    wal: true,
    timeout: 0,
    syncMode: 'NORMAL',
    writeRatio: 0.2,
    useBeginImmediate: true,
    useDeferredTx: false,
    keepParentOpen: true,
  });

  const mixedWalDeferred = await runConcurrentTest('mixed_wal_deferred', {
    workers: 4,
    opsPerWorker: 1000,
    wal: true,
    timeout: 5000,
    syncMode: 'NORMAL',
    writeRatio: 0.2,
    useBeginImmediate: false,
    useDeferredTx: true,
    keepParentOpen: true,
  });

  const mixedWalRecommended = await runConcurrentTest('mixed_wal_recommended', {
    workers: 4,
    opsPerWorker: 1000,
    wal: true,
    timeout: 5000,
    syncMode: 'NORMAL',
    writeRatio: 0.2,
    useBeginImmediate: true,
    useDeferredTx: false,
    keepParentOpen: true,
  });

  // 2. Sustained write scaling (1, 2, 4, 8, 16 concurrent writers, 1,000 writes each)
  const writeScaling = [];
  for (const w of [1, 2, 4, 8, 16]) {
    const res = await runConcurrentTest(`write_scale_${w}`, {
      workers: w,
      opsPerWorker: 1000,
      wal: true,
      timeout: 5000,
      syncMode: 'NORMAL',
      writeRatio: 1,
      useBeginImmediate: true,
      useDeferredTx: false,
      keepParentOpen: true,
    });
    writeScaling.push(res);
  }

  // 3. BEGIN DEFERRED upgrade pitfall
  const deferredPitfall = testDeferredVsImmediatePitfall();

  // 4. Bulk insert & 110k indexed read
  const bulkAndRead = testBulkInsertAnd100kRead();

  // 5. Online backup (100k rows)
  const backupResult = await testOnlineBackup();

  const report = {
    environment: {
      nodeVersion: process.version,
      sqliteVersion,
      platform: process.platform,
      arch: process.arch,
    },
    mixedWorkload: [mixedDefault, mixedWalNoTimeout, mixedWalDeferred, mixedWalRecommended],
    writeScaling,
    deferredPitfall,
    bulkAndRead,
    backupResult,
  };

  console.log(JSON.stringify(report, null, 2));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
