#!/usr/bin/env python3
"""
Fair 100,000-row Columnar Compression & Analytical SQL Benchmark:
  BloodSQL (ENGINE = COLUMNAR) vs. PostgreSQL 17.12
Both engines run over identical TCP Postgres v3.0 Simple Query connections on the same machine.
"""

import os
import shutil
import socket
import statistics
import struct
import subprocess
import sys
import time

BLOODSQL_BIN = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "bloodsql"))
PG_BIN = "/opt/homebrew/opt/postgresql@17/bin"

NUM_ROWS = 100_000
BATCH_SIZE = 500
WARMUP = 3
ITERS = 30

TENANTS = [f"tenant_{i}" for i in range(10)]
REGIONS = ["us-east", "us-west", "eu-west", "eu-central", "ap-south"]
KINDS = ["pageview", "click", "api_call", "purchase"]
STATUSES = ["ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "retry", "error"]


class BloodWireClient:
    def __init__(self, host: str, port: int, user: str = "postgres", db: str = "postgres"):
        self.sock = socket.create_connection((host, port), timeout=30.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self._startup(user, db)

    def _recv_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("unexpected EOF from server")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _startup(self, user: str, db: str):
        params = f"user\x00{user}\x00database\x00{db}\x00\x00".encode()
        body = struct.pack("!I", 196608) + params
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        self._read_until_ready()

    def _read_until_ready(self):
        rows = []
        tag = ""
        err = None
        while True:
            hdr = self._recv_exact(5)
            mtype = hdr[0:1]
            mlen = struct.unpack("!I", hdr[1:5])[0]
            body = self._recv_exact(mlen - 4) if mlen > 4 else b""
            if mtype == b"Z":
                if err is not None:
                    raise RuntimeError(f"SQL error: {err}")
                return rows, tag
            elif mtype == b"D":
                ncols = struct.unpack("!H", body[0:2])[0]
                pos = 2
                row = []
                for _ in range(ncols):
                    vlen = struct.unpack("!i", body[pos : pos + 4])[0]
                    pos += 4
                    if vlen == -1:
                        row.append(None)
                    else:
                        row.append(body[pos : pos + vlen].decode())
                        pos += vlen
                rows.append(row)
            elif mtype == b"C":
                tag = body[:-1].decode() if body.endswith(b"\x00") else body.decode()
            elif mtype == b"E":
                err = body.decode(errors="replace")

    def query(self, sql: str):
        payload = sql.encode() + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", len(payload) + 4) + payload)
        return self._read_until_ready()

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except Exception:
            pass
        self.sock.close()


def wait_port(port: int, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"port {port} did not open")


def generate_batches():
    """Deterministic 100K-row realistic event dataset (8 columns)."""
    batches = []
    x = 123456789
    for base in range(0, NUM_ROWS, BATCH_SIZE):
        tuples = []
        for i in range(base, base + BATCH_SIZE):
            # Fast LCG PRNG for reproducible realistic distributions
            x = (1103515245 * x + 12345) & 0x7FFFFFFF
            tenant = TENANTS[i % len(TENANTS)]
            region = REGIONS[(i // 10) % len(REGIONS)]
            kind = KINDS[x % len(KINDS)]
            status = STATUSES[(x >> 4) % len(STATUSES)]
            # Most latencies 10..200ms; a realistic latency spike cluster in rows 60K..70K
            if 60000 <= i < 70000 and (i % 5 == 0):
                latency_ms = 750 + (x % 250)
            else:
                latency_ms = 10 + (x % 190)
            bytes_in = 256 + ((x >> 8) % 8192)
            amount = (50 + ((x >> 12) % 4950)) if kind == "purchase" else 0
            tuples.append(
                f"({i + 1},'{tenant}','{region}','{kind}','{status}',{latency_ms},{bytes_in},{amount})"
            )
        batches.append("INSERT INTO events VALUES " + ",".join(tuples))
    return batches


def dir_size_bytes(path: str, suffix: str = "") -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            if not suffix or f.endswith(suffix):
                total += os.path.getsize(os.path.join(root, f))
    return total


def bench_queries(client: BloodWireClient, queries):
    results = {}
    for name, sql in queries:
        for _ in range(WARMUP):
            rows, _ = client.query(sql)
        times_ms = []
        last_rows = None
        for _ in range(ITERS):
            t0 = time.perf_counter()
            last_rows, _ = client.query(sql)
            t1 = time.perf_counter()
            times_ms.append((t1 - t0) * 1000.0)
        results[name] = {
            "p50_ms": statistics.median(times_ms),
            "mean_ms": statistics.mean(times_ms),
            "min_ms": min(times_ms),
            "rows": last_rows,
        }
    return results


def main():
    pg_dir = "/tmp/bench_col_pg"
    bs_dir = "/tmp/bench_col_blood"
    for d in (pg_dir, bs_dir):
        if os.path.exists(d):
            shutil.rmtree(d)

    print(f"Generating {NUM_ROWS:,} realistic 8-column event rows ({NUM_ROWS // BATCH_SIZE} batches of {BATCH_SIZE})...")
    batches = generate_batches()

    queries = [
        ("Q1: Global Agg (COUNT/SUM/MIN/MAX)", "SELECT COUNT(*), SUM(amount), MIN(latency_ms), MAX(latency_ms) FROM events"),
        ("Q2: Filtered Agg (tenant + kind)", "SELECT COUNT(*), SUM(amount), AVG(latency_ms) FROM events WHERE tenant = 'tenant_3' AND kind = 'purchase'"),
        ("Q3: Selective Range (latency >= 750)", "SELECT COUNT(*), SUM(amount) FROM events WHERE latency_ms >= 750"),
        ("Q4: GROUP BY tenant (10 groups)", "SELECT tenant, COUNT(*), SUM(amount), AVG(latency_ms) FROM events GROUP BY tenant"),
        ("Q5: Filtered GROUP BY region", "SELECT region, COUNT(*), SUM(amount) FROM events WHERE status = 'ok' GROUP BY region"),
    ]

    pg_proc = None
    bs_proc = None
    try:
        # 1. Start PostgreSQL 17.12
        subprocess.run(
            [f"{PG_BIN}/initdb", "-D", pg_dir, "-U", "postgres", "--auth=trust", "--no-sync"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        pg_port = 15532
        pg_proc = subprocess.Popen(
            [
                f"{PG_BIN}/postgres",
                "-D", pg_dir,
                "-p", str(pg_port),
                "-k", pg_dir,
                "-c", "listen_addresses=127.0.0.1",
                "-c", "synchronous_commit=off",
                "-c", "shared_buffers=256MB",
                "-c", "work_mem=64MB",
                "-c", "max_parallel_workers_per_gather=0",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_port(pg_port)

        # 2. Start BloodSQL
        bs_port = 15533
        bs_peer = 17533
        bs_proc = subprocess.Popen(
            [
                BLOODSQL_BIN, "start",
                "--data", bs_dir,
                "--blood-port", str(bs_port),
                "--peer-port", str(bs_peer),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_port(bs_port)

        # 3. Load PostgreSQL 17.12
        pg = BloodWireClient("127.0.0.1", pg_port)
        pg.query(
            "CREATE TABLE events ("
            "id BIGINT, tenant TEXT, region TEXT, kind TEXT, status TEXT, "
            "latency_ms BIGINT, bytes_in BIGINT, amount BIGINT)"
        )
        t0 = time.perf_counter()
        for sql in batches:
            pg.query(sql)
        pg.query("VACUUM ANALYZE events")
        pg_load_s = time.perf_counter() - t0
        pg_table_bytes = int(pg.query("SELECT pg_table_size('events')")[0][0][0])
        pg_total_bytes = int(pg.query("SELECT pg_total_relation_size('events')")[0][0][0])
        print(f"PostgreSQL 17.12 loaded {NUM_ROWS:,} rows in {pg_load_s:.2f}s | table_size={pg_table_bytes:,} B ({pg_table_bytes/1024/1024:.2f} MB)")

        # 4. Load BloodSQL ENGINE = COLUMNAR
        bs = BloodWireClient("127.0.0.1", bs_port)
        bs.query(
            "CREATE TABLE events ("
            "id BIGINT, tenant TEXT, region TEXT, kind TEXT, status TEXT, "
            "latency_ms BIGINT, bytes_in BIGINT, amount BIGINT"
            ") ENGINE = COLUMNAR SHARD BY tenant"
        )
        t0 = time.perf_counter()
        for sql in batches:
            bs.query(sql)
        bs.query("FLUSH TABLE events")
        bs_load_s = time.perf_counter() - t0
        storage_rows, _ = bs.query("SHOW STORAGE")
        bs_disk_bytes = dir_size_bytes(bs_dir, ".bcol")
        bs_raw_bytes = int(storage_rows[0][5])
        bs_parts = int(storage_rows[0][4])
        print(
            f"BloodSQL COLUMNAR loaded {NUM_ROWS:,} rows in {bs_load_s:.2f}s | "
            f"parts={bs_parts} raw={bs_raw_bytes:,} B disk={bs_disk_bytes:,} B ({bs_disk_bytes/1024:.1f} KB) | "
            f"vs PG table: {pg_table_bytes / bs_disk_bytes:.1f}x smaller!"
        )

        # 5. Run analytical queries on both engines
        print(f"\nBenchmarking 5 analytical SQL queries ({WARMUP} warmup + {ITERS} timed runs each)...")
        pg_res = bench_queries(pg, queries)
        bs_res = bench_queries(bs, queries)

        # 6. Verify correctness & print comparison table
        print("\n=== STORAGE COMPARISON (100,000 wide 8-column event rows) ===")
        print(f"  PostgreSQL 17.12 heap (pg_table_size) : {pg_table_bytes:>10,} bytes ({pg_table_bytes/1024/1024:.2f} MB)")
        print(f"  BloodSQL COLUMNAR (.bcol on disk)     : {bs_disk_bytes:>10,} bytes ({bs_disk_bytes/1024:.1f} KB)")
        print(f"  Compression vs raw logical bytes      : {bs_raw_bytes / bs_disk_bytes:.1f}x  (raw={bs_raw_bytes:,} B)")
        print(f"  Compression vs PostgreSQL 17.12 heap  : {pg_table_bytes / bs_disk_bytes:.1f}x smaller on disk!")

        print("\n=== ANALYTICAL QUERY LATENCY (p50 ms, single-threaded PG vs BloodSQL COLUMNAR) ===")
        print(f"{'Query':<40} {'PG 17 p50':>11} {'BloodSQL p50':>14} {'Speedup':>10} {'Match':>8}")
        print("-" * 88)
        for name, _ in queries:
            p_ms = pg_res[name]["p50_ms"]
            b_ms = bs_res[name]["p50_ms"]
            speedup = p_ms / b_ms if b_ms > 0 else 0.0

            # Verify exact counts & sums match between Postgres and BloodSQL
            p_rows = sorted(pg_res[name]["rows"], key=lambda r: r[0])
            b_rows = sorted(bs_res[name]["rows"], key=lambda r: r[0])
            ok = len(p_rows) == len(b_rows)
            if ok:
                for pr, br in zip(p_rows, b_rows):
                    for pc, bc in zip(pr, br):
                        if pc == bc:
                            continue
                        try:
                            if abs(float(pc) - float(bc)) <= 0.02:
                                continue
                        except ValueError:
                            pass
                        ok = False
            match_s = "OK" if ok else f"DIFF"
            print(f"{name:<40} {p_ms:>9.3f}ms {b_ms:>12.3f}ms {speedup:>9.1f}x {match_s:>8}")
            if not ok:
                print(f"   PG: {p_rows[:3]}")
                print(f"   BS: {b_rows[:3]}")

        # Also test PG with parallel workers enabled (default max_parallel_workers_per_gather=2) for full transparency!
        pg.query("SET max_parallel_workers_per_gather = 4")
        pg_par = bench_queries(pg, queries)
        print("\n=== BONUS: PostgreSQL 17.12 WITH 4 Parallel Query Workers vs BloodSQL (single-threaded scan) ===")
        print(f"{'Query':<40} {'PG 17 (4w)':>11} {'BloodSQL p50':>14} {'Speedup':>10}")
        print("-" * 80)
        for name, _ in queries:
            p_ms = pg_par[name]["p50_ms"]
            b_ms = bs_res[name]["p50_ms"]
            print(f"{name:<40} {p_ms:>9.3f}ms {b_ms:>12.3f}ms {p_ms / b_ms:>9.1f}x")

        pg.close()
        bs.close()
    finally:
        if bs_proc is not None:
            bs_proc.terminate()
            try:
                bs_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                bs_proc.kill()
        if pg_proc is not None:
            pg_proc.terminate()
            try:
                pg_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pg_proc.kill()
        for d in (pg_dir, bs_dir):
            if os.path.exists(d):
                shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
