#!/usr/bin/env python3
"""
Apples-to-apples PostgreSQL v3.0 TCP wire protocol benchmark:
Compares PostgreSQL 17 vs. BloodSQL on identical hardware, identical TCP client,
and identical SQL queries.
"""

import os
import socket
import struct
import sys
import time
from typing import List, Tuple


class BloodV3Client:
    """Minimal PostgreSQL v3.0 Simple Query client over raw TCP."""

    def __init__(self, host: str, port: int, user: str = "postgres", database: str = "postgres"):
        self.sock = socket.create_connection((host, port), timeout=15)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._startup(user, database)

    def _recv_exact(self, n: int) -> bytes:
        chunks = []
        rem = n
        while rem > 0:
            data = self.sock.recv(rem)
            if not data:
                raise EOFError("unexpected EOF from server")
            chunks.append(data)
            rem -= len(data)
        return b"".join(chunks)

    def _startup(self, user: str, database: str) -> None:
        params = f"user\x00{user}\x00database\x00{database}\x00\x00".encode("utf-8")
        body = struct.pack("!I", 196608) + params
        msg = struct.pack("!I", 4 + len(body)) + body
        self.sock.sendall(msg)
        self._read_until_ready()

    def _read_until_ready(self) -> int:
        rows = 0
        while True:
            hdr = self._recv_exact(5)
            tag = hdr[0:1]
            length = struct.unpack("!I", hdr[1:5])[0]
            payload = self._recv_exact(length - 4) if length > 4 else b""
            if tag == b"Z":
                return rows
            elif tag == b"D":
                rows += 1
            elif tag == b"E":
                raise RuntimeError(f"Server ErrorResponse: {payload!r}")

    def query(self, sql: str) -> int:
        raw = sql.encode("utf-8") + b"\x00"
        msg = b"Q" + struct.pack("!I", 4 + len(raw)) + raw
        self.sock.sendall(msg)
        return self._read_until_ready()

    def close(self) -> None:
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except OSError:
            pass
        self.sock.close()


def percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(len(sorted_vals) * pct))
    return sorted_vals[idx]


def run_bench(label: str, host: str, port: int, user: str, database: str, is_bloodsql: bool,
              n_insert: int = 500, n_point: int = 1000, n_scan: int = 200, n_delete: int = 200,
              blood_async_commit: bool = False) -> None:
    cli = BloodV3Client(host, port, user=user, database=database)
    try:
        if not is_bloodsql:
            cli.query("DROP TABLE IF EXISTS users;")
            cli.query("SET synchronous_commit = off;" if blood_async_commit else "SET synchronous_commit = on;")
            cli.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT, PRIMARY KEY (tenant, id));")
        else:
            cli.query("SET synchronous_commit = off;" if blood_async_commit else "SET synchronous_commit = on;")
            cli.query("CREATE TABLE users (id TEXT, tenant TEXT, name TEXT) SHARD BY tenant;")

        # 1. Sequential INSERTs (autocommit per statement)
        ins_lat = []
        t0 = time.perf_counter()
        for i in range(n_insert):
            tenant = f"t{i % 10}"
            s = time.perf_counter()
            cli.query(f"INSERT INTO users VALUES ('{i}', '{tenant}', 'user_{i}');")
            ins_lat.append((time.perf_counter() - s) * 1000.0)
        ins_total = time.perf_counter() - t0
        ins_lat.sort()

        # 2. Point SELECTs by (tenant, id)
        pt_lat = []
        pt_rows = 0
        t0 = time.perf_counter()
        for i in range(n_point):
            k = i % n_insert
            tenant = f"t{k % 10}"
            s = time.perf_counter()
            pt_rows += cli.query(f"SELECT * FROM users WHERE tenant = '{tenant}' AND id = '{k}';")
            pt_lat.append((time.perf_counter() - s) * 1000.0)
        pt_total = time.perf_counter() - t0
        pt_lat.sort()
        assert pt_rows == n_point, f"expected {n_point} point rows, got {pt_rows}"

        # 3. Tenant prefix / range SELECTs (~50 rows each)
        sc_lat = []
        sc_rows = 0
        t0 = time.perf_counter()
        for i in range(n_scan):
            tenant = f"t{i % 10}"
            s = time.perf_counter()
            sc_rows += cli.query(f"SELECT * FROM users WHERE tenant = '{tenant}';")
            sc_lat.append((time.perf_counter() - s) * 1000.0)
        sc_total = time.perf_counter() - t0
        sc_lat.sort()
        expected_sc = n_scan * (n_insert // 10)
        assert sc_rows == expected_sc, f"expected {expected_sc} scan rows, got {sc_rows}"

        # 4. Point DELETEs
        del_lat = []
        t0 = time.perf_counter()
        for i in range(n_delete):
            tenant = f"t{i % 10}"
            s = time.perf_counter()
            cli.query(f"DELETE FROM users WHERE tenant = '{tenant}' AND id = '{i}';")
            del_lat.append((time.perf_counter() - s) * 1000.0)
        del_total = time.perf_counter() - t0
        del_lat.sort()

        print(f"\n=== {label} ===")
        print(f"  INSERT ({n_insert} rows):     {n_insert / ins_total:9.1f} ops/s | p50={percentile(ins_lat, 0.50):.3f}ms  p95={percentile(ins_lat, 0.95):.3f}ms  p99={percentile(ins_lat, 0.99):.3f}ms")
        print(f"  POINT SELECT ({n_point}):     {n_point / pt_total:9.1f} ops/s | p50={percentile(pt_lat, 0.50):.3f}ms  p95={percentile(pt_lat, 0.95):.3f}ms  p99={percentile(pt_lat, 0.99):.3f}ms")
        print(f"  TENANT SCAN ({n_scan}x50r):   {n_scan / sc_total:9.1f} ops/s | p50={percentile(sc_lat, 0.50):.3f}ms  p95={percentile(sc_lat, 0.95):.3f}ms  p99={percentile(sc_lat, 0.99):.3f}ms")
        print(f"  DELETE ({n_delete} rows):     {n_delete / del_total:9.1f} ops/s | p50={percentile(del_lat, 0.50):.3f}ms  p95={percentile(del_lat, 0.95):.3f}ms  p99={percentile(del_lat, 0.99):.3f}ms")
    finally:
        cli.close()


if __name__ == "__main__":
    mode = sys.argv[1]
    port = int(sys.argv[2])
    n_rows = int(sys.argv[3]) if len(sys.argv) > 3 else 500
    n_pt = int(sys.argv[4]) if len(sys.argv) > 4 else 1000
    n_sc = int(sys.argv[5]) if len(sys.argv) > 5 else 200
    n_del = int(sys.argv[6]) if len(sys.argv) > 6 else 200
    user = os.environ.get("USER", "postgres")
    if mode == "pg_sync":
        run_bench(f"PostgreSQL 17.12 (synchronous_commit=on, {n_rows}r)", "127.0.0.1", port, user, "postgres", is_bloodsql=False, blood_async_commit=False, n_insert=n_rows, n_point=n_pt, n_scan=n_sc, n_delete=n_del)
    elif mode == "pg_async":
        run_bench(f"PostgreSQL 17.12 (synchronous_commit=off, {n_rows}r)", "127.0.0.1", port, user, "postgres", is_bloodsql=False, blood_async_commit=True, n_insert=n_rows, n_point=n_pt, n_scan=n_sc, n_delete=n_del)
    elif mode == "bloodsql_sync":
        run_bench(f"BloodSQL 0.1.0 (synchronous_commit=on, F_BARRIERFSYNC, {n_rows}r)", "127.0.0.1", port, "postgres", "postgres", is_bloodsql=True, blood_async_commit=False, n_insert=n_rows, n_point=n_pt, n_scan=n_sc, n_delete=n_del)
    elif mode == "bloodsql_async":
        run_bench(f"BloodSQL 0.1.0 (synchronous_commit=off, append-only WAL, {n_rows}r)", "127.0.0.1", port, "postgres", "postgres", is_bloodsql=True, blood_async_commit=True, n_insert=n_rows, n_point=n_pt, n_scan=n_sc, n_delete=n_del)
    else:
        raise SystemExit(f"unknown mode: {mode}")
