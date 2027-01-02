#!/usr/bin/env python3
"""
True multi-process (GIL-free) 8-client concurrent PostgreSQL v3.0 benchmark:
Compares PostgreSQL 17.12 vs. BloodSQL 0.1.0 (--shards 8) on identical Apple M6 hardware.
"""

import multiprocessing as mp
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
from bench_pg_vs_bloodsql import BloodV3Client, percentile


def worker_proc(worker_id: int, host: str, port: int, user: str, database: str,
                sync_sql: str, n_insert: int, n_point: int, n_delete: int,
                barrier_ins, barrier_sel, barrier_del, out_q) -> None:
    cli = BloodV3Client(host, port, user=user, database=database)
    try:
        cli.query(sync_sql)
        tenant = f"tenant_{worker_id}"

        # Phase 1: Concurrent INSERTs
        barrier_ins.wait()
        ins_lat = []
        t0 = time.perf_counter()
        for i in range(n_insert):
            s = time.perf_counter()
            cli.query(f"INSERT INTO users VALUES ('{i}', '{tenant}', 'user_{worker_id}_{i}');")
            ins_lat.append((time.perf_counter() - s) * 1000.0)
        ins_dt = time.perf_counter() - t0

        # Phase 2: Concurrent Point SELECTs
        barrier_sel.wait()
        sel_lat = []
        got_rows = 0
        t0 = time.perf_counter()
        for i in range(n_point):
            k = i % n_insert
            s = time.perf_counter()
            got_rows += cli.query(f"SELECT * FROM users WHERE tenant = '{tenant}' AND id = '{k}';")
            sel_lat.append((time.perf_counter() - s) * 1000.0)
        sel_dt = time.perf_counter() - t0
        assert got_rows == n_point, f"worker {worker_id}: expected {n_point} rows, got {got_rows}"

        # Phase 3: Concurrent DELETEs
        barrier_del.wait()
        del_lat = []
        t0 = time.perf_counter()
        for i in range(n_delete):
            s = time.perf_counter()
            cli.query(f"DELETE FROM users WHERE tenant = '{tenant}' AND id = '{i}';")
            del_lat.append((time.perf_counter() - s) * 1000.0)
        del_dt = time.perf_counter() - t0

        out_q.put((worker_id, ins_dt, ins_lat, sel_dt, sel_lat, del_dt, del_lat))
    finally:
        cli.close()


def run_concurrent(label: str, host: str, port: int, user: str, database: str,
                   is_bloodsql: bool, sync_sql: str, clients: int = 8,
                   n_insert: int = 2000, n_point: int = 4000, n_delete: int = 500) -> None:
    setup = BloodV3Client(host, port, user=user, database=database)
    try:
        if not is_bloodsql:
            setup.query("DROP TABLE IF EXISTS users;")
            setup.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT, PRIMARY KEY (tenant, id));")
        else:
            setup.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT) SHARD BY tenant;")
    finally:
        setup.close()

    b_ins = mp.Barrier(clients)
    b_sel = mp.Barrier(clients)
    b_del = mp.Barrier(clients)
    q = mp.Queue()

    procs = [
        mp.Process(
            target=worker_proc,
            args=(w, host, port, user, database, sync_sql, n_insert, n_point, n_delete, b_ins, b_sel, b_del, q),
        )
        for w in range(clients)
    ]
    for p in procs:
        p.start()

    results = [q.get() for _ in range(clients)]
    for p in procs:
        p.join()
        assert p.exitcode == 0, f"worker exited with code {p.exitcode}"

    # Aggregate throughput = total ops / max wall-clock phase duration across workers
    max_ins = max(r[1] for r in results)
    max_sel = max(r[3] for r in results)
    max_del = max(r[5] for r in results)

    all_ins_lat = sorted(v for r in results for v in r[2])
    all_sel_lat = sorted(v for r in results for v in r[4])
    all_del_lat = sorted(v for r in results for v in r[6])

    tot_ins = clients * n_insert
    tot_sel = clients * n_point
    tot_del = clients * n_delete

    print(f"\n=== {label} ({clients} concurrent clients) ===")
    print(f"  INSERT ({tot_ins:5d} ops):   {tot_ins / max_ins:9.1f} ops/s | p50={percentile(all_ins_lat, 0.50):.3f}ms  p95={percentile(all_ins_lat, 0.95):.3f}ms  p99={percentile(all_ins_lat, 0.99):.3f}ms")
    print(f"  SELECT ({tot_sel:5d} ops):   {tot_sel / max_sel:9.1f} ops/s | p50={percentile(all_sel_lat, 0.50):.3f}ms  p95={percentile(all_sel_lat, 0.95):.3f}ms  p99={percentile(all_sel_lat, 0.99):.3f}ms")
    print(f"  DELETE ({tot_del:5d} ops):   {tot_del / max_del:9.1f} ops/s | p50={percentile(all_del_lat, 0.50):.3f}ms  p95={percentile(all_del_lat, 0.95):.3f}ms  p99={percentile(all_del_lat, 0.99):.3f}ms")


if __name__ == "__main__":
    mode = sys.argv[1]
    port = int(sys.argv[2])
    clients = int(sys.argv[3]) if len(sys.argv) > 3 else 8
    user = os.environ.get("USER", "postgres")

    if mode == "pg_async":
        run_concurrent("PostgreSQL 17.12 (synchronous_commit=off)", "127.0.0.1", port, user, "postgres", False, "SET synchronous_commit = off;", clients)
    elif mode == "pg_sync":
        run_concurrent("PostgreSQL 17.12 (synchronous_commit=on, default open_datasync)", "127.0.0.1", port, user, "postgres", False, "SET synchronous_commit = on;", clients, n_insert=500, n_point=2000, n_delete=200)
    elif mode == "pg_fullfsync":
        run_concurrent("PostgreSQL 17.12 (wal_sync_method=fsync_writethrough / F_FULLFSYNC)", "127.0.0.1", port, user, "postgres", False, "SET synchronous_commit = on;", clients, n_insert=200, n_point=2000, n_delete=100)
    elif mode == "bloodsql_async":
        run_concurrent("BloodSQL 0.1.0 (--shards 8, synchronous_commit=off)", "127.0.0.1", port, "postgres", "postgres", True, "SET synchronous_commit = off;", clients)
    elif mode == "bloodsql_sync":
        run_concurrent("BloodSQL 0.1.0 (--shards 8, GroupCommit + F_BARRIERFSYNC)", "127.0.0.1", port, "postgres", "postgres", True, "SET synchronous_commit = on;", clients, n_insert=500, n_point=2000, n_delete=200)
    elif mode == "bloodsql_stable":
        run_concurrent("BloodSQL 0.1.0 (--shards 8, GroupCommit + F_FULLFSYNC)", "127.0.0.1", port, "postgres", "postgres", True, "SET synchronous_commit = stable;", clients, n_insert=200, n_point=2000, n_delete=100)
    else:
        raise SystemExit(f"unknown mode: {mode}")
