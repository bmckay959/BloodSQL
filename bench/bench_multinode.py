#!/usr/bin/env python3
"""
Real Multi-Process Scale-Out Benchmark:
  1. Read Scale-Out: 1 Primary + 2 Read-Only Replicas (3 BloodSQL OS processes, 12 clients)
     vs. PostgreSQL 17.12 (12 clients)
  2. Sharded Primary Scale-Out: 2 Primary BloodSQL OS processes after live
     `SPLIT TABLE users AT 'tenant_4' TO node2` (8 clients, both async & true F_FULLFSYNC)
     vs. PostgreSQL 17.12 (8 clients)
"""

import multiprocessing as mp
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
from bench_pg_vs_bloodsql import BloodV3Client, percentile


def read_worker(worker_id: int, port: int, user: str, n_rows: int, n_reads: int, barrier, out_q) -> None:
    cli = BloodV3Client("127.0.0.1", port, user=user, database="postgres")
    try:
        barrier.wait()
        lats = []
        got = 0
        t0 = time.perf_counter()
        for i in range(n_reads):
            k = (worker_id * 97 + i) % n_rows
            tenant = f"tenant_{k % 12:02d}"
            s = time.perf_counter()
            got += cli.query(f"SELECT * FROM users WHERE tenant = '{tenant}' AND id = '{k}';")
            lats.append((time.perf_counter() - s) * 1000.0)
        dt = time.perf_counter() - t0
        assert got == n_reads, f"worker {worker_id}: expected {n_reads}, got {got}"
        out_q.put((dt, lats))
    finally:
        cli.close()


def sharded_worker(worker_id: int, port: int, user: str, sync_sql: str,
                   n_insert: int, n_select: int, n_delete: int,
                   b_ins, b_sel, b_del, out_q) -> None:
    cli = BloodV3Client("127.0.0.1", port, user=user, database="postgres")
    try:
        cli.query(sync_sql)
        tenant = f"tenant_{worker_id}"

        b_ins.wait()
        ins_lat = []
        t0 = time.perf_counter()
        for i in range(n_insert):
            s = time.perf_counter()
            cli.query(f"INSERT INTO users VALUES ('{i}', '{tenant}', 'u_{worker_id}_{i}');")
            ins_lat.append((time.perf_counter() - s) * 1000.0)
        ins_dt = time.perf_counter() - t0

        b_sel.wait()
        sel_lat = []
        got = 0
        t0 = time.perf_counter()
        for i in range(n_select):
            k = i % n_insert
            s = time.perf_counter()
            got += cli.query(f"SELECT * FROM users WHERE tenant = '{tenant}' AND id = '{k}';")
            sel_lat.append((time.perf_counter() - s) * 1000.0)
        sel_dt = time.perf_counter() - t0
        assert got == n_select, f"worker {worker_id}: expected {n_select}, got {got}"

        b_del.wait()
        del_lat = []
        t0 = time.perf_counter()
        for i in range(n_delete):
            s = time.perf_counter()
            cli.query(f"DELETE FROM users WHERE tenant = '{tenant}' AND id = '{i}';")
            del_lat.append((time.perf_counter() - s) * 1000.0)
        del_dt = time.perf_counter() - t0

        out_q.put((ins_dt, ins_lat, sel_dt, sel_lat, del_dt, del_lat))
    finally:
        cli.close()


def run_read_scaleout(label: str, ports: list, user: str, is_bloodsql: bool,
                      clients: int = 12, seed_rows: int = 600, reads_per_client: int = 4000) -> None:
    # Seed rows on Primary (ports[0]) if needed
    if not is_bloodsql:
        setup = BloodV3Client("127.0.0.1", ports[0], user=user, database="postgres")
        try:
            setup.query("DROP TABLE IF EXISTS users;")
            setup.query("SET synchronous_commit = off;")
            setup.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT, PRIMARY KEY (tenant, id));")
            for k in range(seed_rows):
                t = f"tenant_{k % 12:02d}"
                setup.query(f"INSERT INTO users VALUES ('{k}', '{t}', 'user_{k}');")
        finally:
            setup.close()

    barrier = mp.Barrier(clients)
    q = mp.Queue()
    procs = [
        mp.Process(target=read_worker, args=(w, ports[w % len(ports)], user, seed_rows, reads_per_client, barrier, q))
        for w in range(clients)
    ]
    for p in procs:
        p.start()
    res = [q.get() for _ in range(clients)]
    for p in procs:
        p.join()
        assert p.exitcode == 0

    max_dt = max(r[0] for r in res)
    all_lats = sorted(v for r in res for v in r[1])
    tot = clients * reads_per_client
    print(f"\n=== {label} ({clients} clients across {len(ports)} node(s)) ===")
    print(f"  POINT SELECT ({tot} ops): {tot / max_dt:9.1f} ops/s | p50={percentile(all_lats, 0.50):.3f}ms  p95={percentile(all_lats, 0.95):.3f}ms  p99={percentile(all_lats, 0.99):.3f}ms")


def run_2node_sharded(label: str, port_left: int, port_right: int, sync_sql: str,
                      n_insert: int, n_select: int, n_delete: int) -> None:
    setup = BloodV3Client("127.0.0.1", port_left, user="postgres", database="postgres")
    try:
        setup.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT) SHARD BY tenant;")
        setup.query("SPLIT TABLE users AT 'tenant_4' TO node2;")
    finally:
        setup.close()

    clients = 8
    b_ins = mp.Barrier(clients)
    b_sel = mp.Barrier(clients)
    b_del = mp.Barrier(clients)
    q = mp.Queue()

    procs = [
        mp.Process(
            target=sharded_worker,
            args=(w, port_left if w < 4 else port_right, "postgres", sync_sql,
                  n_insert, n_select, n_delete, b_ins, b_sel, b_del, q),
        )
        for w in range(clients)
    ]
    for p in procs:
        p.start()
    res = [q.get() for _ in range(clients)]
    for p in procs:
        p.join()
        assert p.exitcode == 0

    max_ins = max(r[0] for r in res)
    max_sel = max(r[2] for r in res)
    max_del = max(r[4] for r in res)
    all_ins = sorted(v for r in res for v in r[1])
    all_sel = sorted(v for r in res for v in r[3])
    all_del = sorted(v for r in res for v in r[5])

    ti, ts, td = clients * n_insert, clients * n_select, clients * n_delete
    print(f"\n=== {label} (8 clients across 2 Primary OS processes) ===")
    print(f"  INSERT ({ti:5d} ops):   {ti / max_ins:9.1f} ops/s | p50={percentile(all_ins, 0.50):.3f}ms  p95={percentile(all_ins, 0.95):.3f}ms  p99={percentile(all_ins, 0.99):.3f}ms")
    print(f"  SELECT ({ts:5d} ops):   {ts / max_sel:9.1f} ops/s | p50={percentile(all_sel, 0.50):.3f}ms  p95={percentile(all_sel, 0.95):.3f}ms  p99={percentile(all_sel, 0.99):.3f}ms")
    print(f"  DELETE ({td:5d} ops):   {td / max_del:9.1f} ops/s | p50={percentile(all_del, 0.50):.3f}ms  p95={percentile(all_del, 0.95):.3f}ms  p99={percentile(all_del, 0.99):.3f}ms")


def seed_bloodsql_primary(port: int, seed_rows: int = 600) -> None:
    cli = BloodV3Client("127.0.0.1", port, user="postgres", database="postgres")
    try:
        cli.query("SET synchronous_commit = off;")
        cli.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT) SHARD BY tenant;")
        for k in range(seed_rows):
            t = f"tenant_{k % 12:02d}"
            cli.query(f"INSERT INTO users VALUES ('{k}', '{t}', 'user_{k}');")
    finally:
        cli.close()


if __name__ == "__main__":
    cmd = sys.argv[1]
    user = os.environ.get("USER", "postgres")
    if cmd == "seed_bs":
        seed_bloodsql_primary(int(sys.argv[2]), 600)
    elif cmd == "pg_reads_12c":
        run_read_scaleout("PostgreSQL 17.12 (1 node)", [int(sys.argv[2])], user, is_bloodsql=False, clients=12)
    elif cmd == "bs_reads_3node":
        ports = [int(p) for p in sys.argv[2].split(",")]
        run_read_scaleout("BloodSQL 0.1.0 (1 Primary + 2 Read-Only Replicas)", ports, "postgres", is_bloodsql=True, clients=12)
    elif cmd == "bs_2primary_async":
        run_2node_sharded("BloodSQL 0.1.0 (2 Sharded Primaries, sync=off)", int(sys.argv[2]), int(sys.argv[3]),
                          "SET synchronous_commit = off;", 2000, 4000, 500)
    elif cmd == "bs_2primary_fullfsync":
        run_2node_sharded("BloodSQL 0.1.0 (2 Sharded Primaries, GroupCommit + F_FULLFSYNC)", int(sys.argv[2]), int(sys.argv[3]),
                          "SET synchronous_commit = stable;", 200, 2000, 100)
    else:
        raise SystemExit(f"unknown cmd: {cmd}")
