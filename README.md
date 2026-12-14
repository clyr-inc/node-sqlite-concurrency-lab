# node-sqlite-concurrency-lab

Reproducible concurrency, WAL mode, `BEGIN IMMEDIATE`, bulk insert, write-saturation, and `backup()` verification for Node.js built-in `node:sqlite`.

No external npm dependencies are required. Tested on official `node:24-slim` (`v24.24.0`, SQLite `3.54.1`) with network access disabled (`--network=none`).

## Quick Start (Isolated Container)

```bash
docker run --rm --network=none --cap-drop=ALL --security-opt=no-new-privileges \
  -v "$(pwd):/work" -w /work node:24-slim node verify.mjs
```

## What `verify.mjs` Measures

1. **Mixed Workload (4 OS processes, 4,000 ops: 80% read / 20% write)**
   - `mixed_default`: `DELETE` journal mode, `timeout: 0`, `synchronous = FULL`
   - `mixed_wal_no_timeout`: `WAL` mode, `timeout: 0`, `BEGIN IMMEDIATE`
   - `mixed_wal_deferred`: `WAL` mode, `timeout: 5000`, `BEGIN` (DEFERRED) -> `SELECT` -> `UPDATE`
   - `mixed_wal_recommended`: `WAL` mode, `timeout: 5000`, `synchronous = NORMAL`, `BEGIN IMMEDIATE`
2. **Sustained Write Scaling (1, 2, 4, 8, 16 concurrent writers × 1,000 writes)**
   - Shows single-writer lock serialization as concurrent writers increase.
3. **`BEGIN` (DEFERRED) Upgrade Deadlock Pitfall**
   - Reproduces immediate `SQLITE_BUSY` (`database is locked`) in <1 ms even when `timeout: 5000` is configured.
4. **Bulk Insert & 110k-Row Indexed Read**
   - Compares 10,000 autocommit inserts vs. 100,000 inserts in a single `BEGIN IMMEDIATE ... COMMIT` transaction, plus 1,000 indexed lookups.
5. **Online Backup (`node:sqlite` `backup()`)**
   - Copies a 100,000-row WAL database to a separate file and verifies the row count.

## Sample Output (`node:24-slim` / `v24.24.0` / SQLite `3.54.1` / `linux/arm64`)

| Scenario | Total Ops | Succeeded | `SQLITE_BUSY` Errors | Error Rate |
|---|---:|---:|---:|---:|
| `mixed_default` (`DELETE`, `timeout: 0`) | 4,000 | 593 | 3,407 | 85.17% |
| `mixed_wal_no_timeout` (`WAL`, `timeout: 0`) | 4,000 | 3,749 | 251 | 6.28% |
| `mixed_wal_deferred` (`WAL`, `timeout: 5000`, `BEGIN`) | 4,000 | 3,601 | 399 | 9.98% |
| `mixed_wal_recommended` (`WAL`, `timeout: 5000`, `BEGIN IMMEDIATE`) | 4,000 | 4,000 | 0 | 0% |

## License

MIT
