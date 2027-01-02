# BloodSQL

> **Status: Experimental Pre-Alpha Prototype** — Built in [Blood](https://github.com/anomalyco/blood) (`v0.0.29`, itself pre-alpha). Not production-ready. Contributions, experiments, and architectural feedback are very welcome!

**BloodSQL** is a first-principles, sharded Primary / Read-Only **HTAP (Row + Columnar)** SQL database written in **Blood** (Anomaly's zero-GC, compile-time ownership, typed-effects systems language).

It is built around one core principle: **a single-machine database is just a 1-shard, 1-primary, 0-replica cluster.** You start on one machine with zero external coordinators (no ZooKeeper/etcd), scale reads by attaching Read-Only Replicas (`--follow`), scale writes horizontally by joining peer nodes (`--join`) and running live zero-copy range splits (`SPLIT TABLE ... AT '...' TO nodeN`), and mix operational `ENGINE = ROW` tables with compressed, analytics-optimized `ENGINE = COLUMNAR` tables backed by **local NVMe and/or Cloudflare R2 / S3 cold-tier object storage**—all over the **PostgreSQL v3.0 wire protocol** (`psql`-compatible).

---

## Architecture

```text
                    psql / PostgreSQL v3.0 Clients
                                 │
                   ┌─────────────▼─────────────┐
                   │   Postgres v3.0 Listener  │  (16 concurrent worker threads)
                   │  • ACID TX + 2PC + MVCC   │  (BEGIN/COMMIT/ROLLBACK, 'T'/'I')
                   │  • Cross-Node SQL Router  │  + Multi-Node Raft Catalog (SHOW RAFT)
                   └──────┬─────────────┬──────┘
                          │             │
        ENGINE = ROW      │             │  ENGINE = COLUMNAR
        (Lock-Striped)    ▼             ▼  (4-Way Striped + Lock-Free Snapshots)
          ┌───────────────────────┐   ┌───────────────────────────────┐
          │   ShardEngine (LSM)   │   │  ColumnTable (HTAP / OLAP)    │
          │  • O(1) latest index  │   │  • Delta+ZigZag+Zstd (Int64)  │
          │  • Memtable + SSTables│   │  • Dict+RLE+Zstd (Text)       │
          │  • Atomic Manifest    │   │  • Zone Maps + Column Pruning │
          │  • Zero-copy splits   │   │  • .del Delete Bitmaps + COW  │
          │  • Hot-standby WAL    │   │  • Distributed Partial Agg    │
          │    + Auto Failover    │   │  • RO Replica Sync + buf.wal  │
          └──────────┬────────────┘   └───────────────┬───────────────┘
                     ▼                                ▼
          ┌───────────────────────┐   ┌───────────────────────────────┐
          │   WalSink (Typed Eff) │   │  ObjectStore (Typed Effect)   │
          │  • Direct (MemFs/test)│   │  • Disabled (local-only)      │
          │  • Pooled (8x striped)│   │  • Mem (deterministic tests)  │
          │  • GroupCommit Actor  │   │  • S3 / Cloudflare R2 (SigV4) │
          │    (F_FULLFSYNC + WAL │   │    Stateless empty-disk boot, │
          │     + tx_2pc.wal)     │   │    HTTP Range pruning & spill │
          └───────────────────────┘   └───────────────────────────────┘
```

### Why Blood?
BloodSQL leans directly on Blood's language-level capabilities:
* **Zero-GC Native Code (`blood build --release`)**: Tight, predictable tail latency (`p99 < 100 µs` on point reads) and fast columnar scans with built-in `std.compress.zstd`.
* **Typed Effects (`service` / `layer` / `needs` / `provide`)**:
  * `WalSink` swaps cleanly between `WalSink.Direct` (tests/`std.sys.MemFs`), `WalSink.Pooled` (8-way lock-striped open descriptors), and `WalSink.GroupCommit` (coalesced durable `fsync` actor) without changing engine code.
  * `ObjectStore` swaps cleanly between `ObjectStore.Disabled`, `ObjectStore.Mem` (deterministic tests), and `ObjectStore.S3` (real SigV4 HTTP/HTTPS client via `s3.sigv4`, `http`, `http.tls`, `crypto.awslc`, `tls.awslc`).
* **Linear Resource Safety**: Open OS file descriptors (`std.os.Fd`), `Channel`/`Sink` handles, and background `Task`s are statically checked against leaks at compile time.
* **Built-In Model Checking (`verify.spec`)**: [verify_model.blood](verify_model.blood) exhaustively explores reachable interleavings of writes, async replication, shard splits, handoffs, and zombie-primary epoch fencing.

---

## Quick Start

### Prerequisites
* [Blood `0.0.29`](https://github.com/anomalyco/blood) on your `PATH`
* Optional: `psql` (any PostgreSQL client)

### Build, Test & Run the In-Memory Scaling Demo
```bash
blood check
blood lint
blood test
blood build --release -o ./bloodsql

# Walkthrough: 1 node -> SSTable flush -> Read-Only Replica -> 2-shard live rebalance
./bloodsql demo
```

### Run a Live 3-Node Cluster Locally
```bash
# Terminal 1 — Primary Seed (Node 1; default Blood wire port is 12080 — 120/80!)
./bloodsql start --data ./n1 --blood-port 12080 --peer-port 7401

# Terminal 2 — Read-Only Replica (Node 2, auto-snapshots + background WAL tailing)
./bloodsql start --data ./n2 --blood-port 12081 --peer-port 7402 --follow 127.0.0.1:7401

# Terminal 3 — Writable Sharded Peer (Node 3)
./bloodsql start --data ./n3 --blood-port 12082 --peer-port 7403 --join 127.0.0.1:7401

# Terminal 4 — Connect via psql (or ./bloodsql sql)
psql -h 127.0.0.1 -p 12080
```
Inside `psql`:
```sql
CREATE TABLE users (id TEXT, tenant TEXT, name TEXT) SHARD BY tenant;
INSERT INTO users VALUES ('1', 'acme', 'Alice');
INSERT INTO users VALUES ('2', 'zeta', 'Zara');
BEGIN;
UPDATE users SET name = 'Alicia' WHERE tenant = 'acme' AND id = '1';
INSERT INTO users VALUES ('3', 'zeta', 'Zed');
COMMIT;
SPLIT TABLE users AT 'm' TO node3;
SELECT * FROM users LIMIT 10;
SHOW TOPOLOGY;
SHOW RAFT;
```

You can also run single-machine multi-shard parallel mode (up to 8 independent local shards & WALs):
```bash
./bloodsql start --data ./node1 --blood-port 12080 --shards 8
```

---

## Data Types

Columns accept Postgres type names: `SMALLINT`, `INT`, `BIGINT`, `REAL`, `DOUBLE PRECISION`, `NUMERIC(p, s)` (up to 28 digits; bare `NUMERIC` is `NUMERIC(28, 9)`), `BOOLEAN`, `TEXT`, `BYTEA`, `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`, `UUID`, and `JSONB`, with optional `NOT NULL`.

`INSERT`, `UPDATE`, `COPY`, and pipes reject values that do not fit their column. Filters, sorting, joins, and expressions follow Postgres rules. `DATE_TRUNC` and `TTL` also accept `BIGINT` Unix epoch seconds.

Row tables store typed binary rows, and columnar tables store typed values in `.bcol` v2 parts. Data directories written before this format cannot be opened, so start from an empty directory and upgrade every node in a cluster together.

---

## Columnar Tables (`ENGINE = COLUMNAR`) & Cloudflare R2 / S3 Cold Tier

BloodSQL supports compressed, analytics-optimized columnar tables alongside operational row tables in the same database:

* **Encodings & Compression**: Every column is stored in its native type with a NULL bitmap. Integer and temporal columns pick the smallest of **Delta + ZigZag**, bit-packed offsets, and fixed width; `TEXT`, `BYTEA`, and `JSONB` use **Dictionary + RLE** or plain storage; floats use byte planes and booleans use bitmaps. Zstd compression is configurable per table (`'zstd'` or `'none'`).
* **Bounded `ORDER BY ... LIMIT`**: Row and columnar scans keep only the `OFFSET + LIMIT` rows they need, and each peer does the same before the coordinator merges. Columnar scans read the most promising parts first and stop once the remaining parts cannot contribute.
* **Zone Maps & Column Pruning**: Every immutable `.bcol` part stores `[min, max, sum, distinct]` zone maps and exact per-column byte offsets. Unfiltered aggregations answer in $O(\text{parts})$ from metadata; filtered queries skip non-matching parts and lazily read only referenced columns via `Fs.read_at` (local) or **HTTP `Range: bytes=start-end`** (R2/S3).
* **Full `UPDATE`, `DELETE`, and `COMPACT TABLE`**: Mutations never rewrite immutable `.bcol` parts—deletes persist packed CRC32C positional delete bitmaps (`.del`), updates (including expressions such as `SET n = n + 1`) use delete-bitmap + copy-on-write version appends, and `COMPACT TABLE` (manual or automatic via `auto_compact_dead_pct`) rewrites dirty parts and deletes obsolete local & remote objects.
* **Crash-Restart & Stateless Cold-Tier Durability**: Every columnar table persists an atomic CRC32C `col_manifest.bin`, `.del` delete bitmaps, and a torn-tail-safe `buf.wal` (honoring `SET synchronous_commit = off|on|stable`). When R2/S3 cold tiering is enabled, `_meta/schemas.bin`, `col_manifest.bin`, and `.del` bitmaps are mirrored to object storage so a fresh node can boot statelessly on an empty disk.
* **High-Throughput Eventual Columnar Ingest (300B-Scale Architecture)**:
  * **Eventually Consistent Mode**: Set `consistency = 'eventual'`, `publish_interval_s = 30`, and `ingest_wal = 'batched' | 'off'` so writers append at RAM speed with zero reader–writer contention while readers scan only published immutable `.bcol` snapshots (zero hot-buffer copying!).
  * **Streaming `COPY ... FROM STDIN`**: Native Postgres v3 `CopyIn` (`CSV`/`TSV`, `HEADER`, `DELIMITER`) skips SQL AST parsing and streams **1.8M+ rows/sec** directly into sorted, Zstd-compressed `.bcol` parts.
  * **Two-Level Partitioned Manifests & `sort_by` Clustering**: Iceberg-style `"BCML"` root manifest list + 1,024-part bucket manifests (`manifests/b_<k>.bin`) keep flush publishes `O(1)` at 150K+ parts; `sort_by = 'tenant, ts'` clusters rows before encoding to tighten Zone Maps and boost RLE/Delta compression.
  * **Bounded Block LRU Cache & Zero-Copy R2 Replicas**: `--cache-mb` (RAM LRU) + `--disk-cache-dir` (local NVMe) cache hot R2/S3 `Range` column slices (`0` repeat Range GETs on warm queries); Read-Only Replicas on R2-backed tables refresh directly from R2 manifests with zero load on ingest primaries.

### Enabling Cloudflare R2 (Default) or S3-Compatible Storage
```bash
# Cloudflare R2 (defaults to region=auto and https://<account_id>.r2.cloudflarestorage.com)
./bloodsql start --data ./node1 --blood-port 12080 \
  --r2-account-id <YOUR_CF_ACCOUNT_ID> \
  --s3-bucket my-analytics \
  --s3-access-key <R2_ACCESS_KEY> \
  --s3-secret-key <R2_SECRET_KEY>

# Any S3-compatible endpoint (AWS S3, MinIO, Tigris)
./bloodsql start --data ./node1 --blood-port 12080 \
  --s3-endpoint https://s3.us-east-1.amazonaws.com \
  --s3-region us-east-1 \
  --s3-bucket my-analytics \
  --s3-access-key <KEY> --s3-secret-key <SECRET>
```
*(Environment variables `BLOODSQL_R2_ACCOUNT_ID`, `BLOODSQL_S3_ENDPOINT`, `BLOODSQL_S3_BUCKET`, `BLOODSQL_S3_REGION`, `BLOODSQL_S3_PREFIX`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` are also supported.)*

### Columnar SQL Examples & Per-Table Config
```sql
-- 1. Local-only columnar table (custom segment size & auto-compaction)
CREATE TABLE events (
    id BIGINT, tenant TEXT, region TEXT, kind TEXT, status TEXT,
    latency_ms BIGINT, bytes_in BIGINT, amount BIGINT
) ENGINE = COLUMNAR SHARD BY tenant
WITH (part_rows = 65536, auto_compact_dead_pct = 25, compression = 'zstd', cache_columns = true);

-- 2. Hybrid spill (keep 512 MB hot on local NVMe, automatically spill older .bcol parts to R2)
CREATE TABLE telemetry (id BIGINT, tenant TEXT, kind TEXT, val BIGINT)
ENGINE = COLUMNAR WITH (part_rows = 65536, cold_tier = 'r2', hot_local_mb = 512, cache_columns = false);

-- 3. Cold-tier-only + Eventually Consistent 300B-scale ingest (R2 + sort_by + COPY FROM STDIN)
CREATE TABLE archive_logs (ts BIGINT, tenant TEXT, kind TEXT, amount BIGINT)
ENGINE = COLUMNAR WITH (
    consistency = 'eventual', publish_interval_s = 30, ingest_wal = 'batched',
    part_rows = 2000000, sort_by = 'tenant, ts', cold_only = true, cache_columns = false
);
-- Stream CSV bulk data via psql (\copy) or standard Postgres COPY protocol:
-- COPY archive_logs FROM STDIN WITH (FORMAT csv, HEADER true);

-- Bulk insert, update, delete, compact, alter live, and inspect storage tiers
INSERT INTO events VALUES
    (1, 'acme', 'us-east', 'click', 'ok', 12, 512, 0),
    (2, 'acme', 'us-east', 'purchase', 'ok', 45, 1024, 250);
UPDATE events SET amount = 300 WHERE id = 2;
DELETE FROM events WHERE latency_ms >= 750;
SELECT tenant, COUNT(*), SUM(amount), AVG(latency_ms) FROM events WHERE status = 'ok' GROUP BY tenant;
ALTER TABLE events SET (part_rows = 32768, auto_compact_dead_pct = 15);
FLUSH TABLE events;
COMPACT TABLE events;
SHOW STORAGE;
```

---

## Benchmarks vs. PostgreSQL 17.12

All benchmarks were run on the **same machine** (**Apple M6, 12 cores, 16 GB RAM, macOS 27.2**) using identical raw-TCP PostgreSQL v3.0 clients ([bench/bench_pg_vs_bloodsql.py](bench/bench_pg_vs_bloodsql.py), [bench/bench_concurrent.py](bench/bench_concurrent.py), [bench/bench_multinode.py](bench/bench_multinode.py), [bench/bench_columnar.py](bench/bench_columnar.py)).

> **Important Benchmark Context:** OLTP benchmarks test **simple shard-key / primary-key queries** (`INSERT`, point `SELECT`, `DELETE`, single-tenant scan). Columnar benchmarks compare hot-in-RAM scans after disk flush (`shared_buffers=256MB` + `VACUUM ANALYZE` on Postgres vs. cached `.bcol` parts on BloodSQL). BloodSQL omits PostgreSQL's full cost-based SQL planner, JOINs, constraints, and full SQL surface—it is **not** a general-purpose Postgres replacement.

### 1. 8 Concurrent Clients — True Power-Loss Durability (`F_FULLFSYNC`)
*PostgreSQL 17.12 (`wal_sync_method = fsync_writethrough`) vs. BloodSQL 0.1.0 (`--shards 8`, `GroupCommit + SyncMode.Stable`)*

| Workload | BloodSQL 0.1.0 (`F_FULLFSYNC`) | PostgreSQL 17.12 (`F_FULLFSYNC`) |
|---|---:|---:|
| **INSERT (1,600 ops)** | **1,054 ops/s** (`p50 7.96ms`) | 998 ops/s (`p50 7.99ms`) |
| **SELECT (16,000 ops)** | **115,403 ops/s** (`p50 0.062ms`) | 98,273 ops/s (`p50 0.070ms`) |
| **DELETE (800 ops)** | **1,076 ops/s** (`p50 7.96ms`) | 1,058 ops/s (`p50 7.94ms`) |

### 2. 8 Concurrent Clients — `synchronous_commit = off` (Async WAL)
| Workload | BloodSQL (`--shards 8`, 1 proc) | BloodSQL (2 Sharded Primary procs) | PostgreSQL 17.12 (1 node) |
|---|---:|---:|---:|
| **SELECT (32,000 ops)** | **147,053 ops/s** (`p50 0.052ms`) | **153,835 ops/s** (`p50 0.049ms`) | 119,779 ops/s (`p50 0.064ms`) |
| **DELETE (4,000 ops)** | **135,000 ops/s** (`p50 0.054ms`) | **132,528 ops/s** (`p50 0.052ms`) | 130,826 ops/s (`p50 0.056ms`) |
| **INSERT (16,000 ops)** | 125,761 ops/s (`p50 0.058ms`) | 131,597 ops/s (`p50 0.054ms`) | **132,006 ops/s** (`p50 0.055ms`) |

### 3. 12 Concurrent Clients — Read Scale-Out (3 OS Processes)
| Topology | Point SELECT (48,000 ops) | p50 |
|---|---:|---:|
| **BloodSQL (1 Primary + 2 Read-Only Replicas)** | **165,853 ops/s** | **0.066ms** |
| **PostgreSQL 17.12 (1 node)** | 147,218 ops/s | 0.075ms |

### 4. Columnar Compression & Analytical SQL (`100,000` Wide 8-Column Event Rows)
*Exact numeric parity verified against PostgreSQL 17.12 on all 5 queries (`bench/bench_columnar.py`)*

| Metric / Query | PostgreSQL 17.12 | BloodSQL (`ENGINE = COLUMNAR`) | Ratio / Speedup |
|---|---:|---:|---:|
| **On-disk size (100K rows)** | 8.92 MB (`9,355,264 B` heap) | **482.5 KB** (`494,060 B`, 7 `.bcol` parts) | **18.9× smaller** (`14.9×` vs. raw) |
| **Bulk ingest (100K rows, 500/batch)** | `0.25 s` | **`0.05 s`** | **5.0× faster** |
| **Q1: Global Agg** (`COUNT/SUM/MIN/MAX`) | `3.573 ms` | **`0.058 ms`** | **61.1×** *(zone-map fast path)* |
| **Q2: Filtered Agg** (`tenant` + `kind`) | `2.488 ms` | **`0.180 ms`** | **13.9×** *(dict-ID pushdown)* |
| **Q3: Selective Range** (`latency >= 750`) | `2.338 ms` | **`0.092 ms`** | **25.5×** *(zone-map part skip)* |
| **Q4: `GROUP BY tenant`** (10 groups) | `6.325 ms` | **`0.467 ms`** | **13.6×** *(dict-ID array agg)* |
| **Q5: Filtered `GROUP BY region`** | `6.199 ms` | **`1.949 ms`** | **3.2×** *(column pruning)* |

---

## Codebase Layout

| File | Responsibility |
|---|---|
| [types.blood](types.blood) | Core IDs (`ShardId`, `Lsn`, `NodeId`), `NodeRole`, `ReadMode`, `DbError` |
| [wal.blood](wal.blood) | CRC32C WAL framing, torn-tail recovery, `WalSink` (`Direct`, 8× `Pooled`, `GroupCommit` + replay) |
| [sstable.blood](sstable.blood) | Immutable `"BSST"` SSTables, key-range pruning, atomic `Manifest` persistence |
| [mvcc.blood](mvcc.blood) | LSM + MVCC engine, $O(1)$ latest index, $O(\log N)$ snapshots, compaction, zero-copy splits |
| [object_store.blood](object_store.blood) | Pluggable `ObjectStore` (`Disabled`, `Mem`, `S3` / Cloudflare R2 SigV4 + HTTP `Range` client) |
| [columnar.blood](columnar.blood) | `ENGINE = COLUMNAR`: Delta/Dict/RLE+Zstd `.bcol` parts, zone maps, `.del` bitmaps, `UPDATE`/`DELETE`/`COMPACT`, `col_manifest.bin` + R2/S3 mirroring, durable `buf.wal`, 4-way lock-striped lock-free snapshot reads, partial aggregation codecs/merger |
| [tx.blood](tx.blood) | ACID multi-statement transactions (`BEGIN`/`COMMIT`/`ROLLBACK`), MVCC snapshot isolation, Read-Your-Own-Writes overlay, First-Committer-Wins `WriteConflict`, durable CRC32C `tx_2pc.wal` Two-Phase Commit & boot recovery |
| [src/tx/row_change.blood](src/tx/row_change.blood) | Row writes paired with their secondary index changes, staged inside transactions and applied as one atomic WAL batch per shard |
| [raft.blood](raft.blood) | Multi-node Raft consensus on `CatalogState` + schemas (`RequestVote`, `AppendEntries`, log compaction + `InstallSnapshot`, persistent `raft_state.bin`, quorum commit, stale-leader fencing) |
| [blood_ext.blood](blood_ext.blood) | PostgreSQL v3.0 Extended Query Protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`), `$1..$N` param binding, typed OIDs, wire `NULL` (`-1`), `information_schema` / `pg_catalog` shims |
| [auth.blood](auth.blood) | Password authentication, RBAC (`CREATE ROLE`/`USER`/`GRANT`/`REVOKE`/`SHOW ROLES`/`SHOW GRANTS`, atomic `rbac.bin`), and typed-effect `PeerAuth` (`--cluster-secret`) MAC verification |
| [query_exec.blood](query_exec.blood) | Rich SQL execution: `BOOL`/`FLOAT64`/`TIMESTAMP`/`UUID`/`JSONB`, `NULL`, `IS NULL`/`IN`/`BETWEEN`/`LIKE`/`!=`/`OR`, `ORDER BY`/`LIMIT`/`OFFSET`/`DISTINCT`, explicit projections, multi-col `GROUP BY` + `HAVING`, secondary indexes, and cross-engine Row×Columnar Hash `JOIN`s |
| [src/sql/typed/](src/sql/typed/) | Typed schemas, validated writes, `COPY` decoding, bound predicates, index plans, projections, joins, and CTEs shared by every executor |
| [obs.blood](obs.blood) | Prometheus `/metrics` & `/healthz` HTTP server (`--metrics-port`), `EXPLAIN <sql>`, `SHOW METRICS`, PITR R2/S3 WAL backup/restore (`BACKUP PITR`, `bloodsql restore`), and linearizability chaos tests |
| [catalog.blood](catalog.blood) | Pure epoch-fenced cluster routing catalog (`CatalogState`, `CatalogOp`, `RemoveNode`) |
| [cluster.blood](cluster.blood) | In-process multi-node engine with per-shard causal `ReadYourWrites` watermarks & MVCC snapshot reads |
| [sql.blood](sql.blood) | SQL parser/executor (row & columnar DDL/DML, `DROP`/`TRUNCATE`/`ALTER ADD COLUMN`, `CREATE INDEX`, `JOIN`, `BEGIN`/`COMMIT`/`ROLLBACK`) |
| [net_peer.blood](net_peer.blood) | Length-prefixed TCP peer RPC (`PullWal`, `GetSnapshot`, `ExecSql`, `Shutdown`) with `PeerAuth` & 2s connect timeouts |
| [cluster_rpc.blood](cluster_rpc.blood) | Multi-node RPC codecs (`JoinCluster`, `SyncClusterState`, `InstallShard`, `ApplyKv`, `ColPartialAgg`, `ColSync`) + `schemas.bin` R2/S3 persistence |
| [live_node.blood](live_node.blood) | Concurrent multi-process `LiveNode` (8 peer RPC workers + 16 Blood workers), hot-standby WAL & columnar replication, Raft heartbeat/election/failover/compaction, follower DDL forwarding, live `SPLIT TABLE` (Row + Columnar migration), `REMOVE NODE`, `SHOW RAFT`/`METRICS` |
| [bloodwire.blood](bloodwire.blood) | PostgreSQL v3.0 wire protocol server (Simple + Extended Query + `COPY FROM STDIN`, auth & RBAC) + 16-worker `ParallelNode` |
| [verify_model.blood](verify_model.blood) | Exhaustive `verify.spec` finite-state safety proof + fault-injection tests |
| [main.blood](main.blood) | CLI entrypoint (`demo`, `start` with `--auth-*`/`--cluster-secret`/`--metrics-port`/`--auto-split-mb`/`--r2-account-id`/`--s3-*`, `restore`, `sql`, `stop`) |
| [Dockerfile](Dockerfile), [k8s/statefulset.yaml](k8s/statefulset.yaml), [.github/workflows/ci.yml](.github/workflows/ci.yml) | Container image, 3-node Kubernetes StatefulSet with `/healthz` & Prometheus scrape annotations, and CI workflow |

---

## Current Limitations & Production-Readiness Status

BloodSQL has completed **Phases 0, 1, 2, 3, and 4** (`30/30` tests passing, `0` lint findings, live multi-process TCP verification passing):

* [x] **P0 Core Safety & HA:** Stateless R2/S3 metadata mirroring, durable `buf.wal` fsync, 4-way lock-striped lock-free columnar snapshot reads, ACID `BEGIN`/`COMMIT`/`ROLLBACK` + crash-safe 2PC, distributed columnar partial aggregation & RO replica sync, and multi-node Raft consensus with automatic primary failover.
* [x] **P1 300B-Scale Eventual Columnar & R2 Engine:** `consistency = 'eventual'`, `publish_interval_s`, `ingest_wal = 'batched'|'off'`, Postgres v3 `COPY ... FROM STDIN` (`1.81M rows/sec`), two-level Iceberg-style `"BCML"` manifests, `sort_by` clustering, bounded RAM/NVMe LRU block cache (`--cache-mb`/`--disk-cache-dir`), zero-copy stateless R2 Read-Only Replicas.
* [x] **P2 Driver Compatibility, Auth & RBAC:** PostgreSQL v3 Extended Query Protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`, `$1..$N`, typed OIDs, wire `NULL`, `information_schema` / `pg_catalog` shims), password authentication, persistent RBAC (`CREATE ROLE`/`USER`/`GRANT`/`REVOKE`/`SHOW ROLES`/`SHOW GRANTS`), and `PeerAuth` (`--cluster-secret`).
* [x] **P3 Richer HTAP SQL, Indexes & Conflict Detection:** `BOOL`/`FLOAT64`/`TIMESTAMP`/`UUID`/`JSONB` + `NULL` semantics, `ORDER BY`/`LIMIT`/`OFFSET`/`DISTINCT`, explicit column projections, `HAVING`, `IN`, `BETWEEN`, `LIKE`, `!=`/`<>`, `IS [NOT] NULL`, `OR`, multi-column `GROUP BY`, `DROP`/`TRUNCATE`/`ALTER TABLE ADD COLUMN`, `CREATE INDEX` + index scans, cross-engine Row×Columnar Hash `JOIN`s, and First-Committer-Wins `WriteConflict` detection.
* [x] **P4 Operability, Raft Hardening & Packaging:** Raft log compaction + `InstallSnapshot`, `REMOVE NODE`, follower-to-leader DDL forwarding, 2s peer RPC connect timeouts, columnar `SPLIT TABLE` row migration, `--auto-split-mb`, Prometheus `/metrics` & `/healthz` (`--metrics-port`), `EXPLAIN`, `SHOW METRICS`, PITR WAL backup/restore (`BACKUP PITR` / `bloodsql restore`), linearizability chaos tests, `Dockerfile`, `k8s/statefulset.yaml`, and GitHub Actions CI.

**Remaining Honest Production-Readiness Gaps:**
* **Upstream Blood `v0.0.29` Pre-Alpha Maturity:** Blood itself is pre-alpha; long-running multi-week memory/concurrency soak testing and upstream runtime hardening remain external dependencies.
* **Server-Side Client TLS (`SSLRequest -> 'S'`):** Blood `v0.0.29`'s `tls.awslc` exposes client-side TLS only. `--tls-cert`/`--tls-key` validates certificate files on startup; deploy behind a TLS-terminating proxy (Envoy, nginx, Cloudflare Tunnel) until server-side TLS accept lands in upstream Blood.
* **Independent Security & Jepsen Audits:** Salted password hashing and peer MAC authentication should be upgraded to audited `SCRAM-SHA-256` / mTLS and verified under multi-day network-partition Jepsen runs before running mission-critical production workloads.

---

## License

[MIT](LICENSE)
