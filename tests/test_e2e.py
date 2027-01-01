#!/usr/bin/env python3
"""Permanent BloodSQL live multi-process E2E & mock-S3 HTTP regression suite."""
from __future__ import annotations
import http.server
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.join(ROOT, "bloodsql")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 5.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"port {port} did not open within {timeout}s")


def recv_exact(s: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        ch = s.recv(n - len(buf))
        if not ch:
            raise EOFError("socket closed")
        buf.extend(ch)
    return bytes(buf)


def read_msg(s: socket.socket):
    hdr = recv_exact(s, 5)
    tag = chr(hdr[0])
    mlen = struct.unpack("!I", hdr[1:5])[0]
    body = recv_exact(s, mlen - 4) if mlen > 4 else b""
    return tag, body


def pg_connect(port: int, user: str = "postgres", password: str | None = None) -> socket.socket:
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    params = b"user\x00" + user.encode() + b"\x00database\x00bloodsql\x00\x00"
    s.sendall(struct.pack("!II", 8 + len(params), 196608) + params)
    while True:
        tag, body = read_msg(s)
        if tag == "R":
            atype = struct.unpack("!I", body[:4])[0]
            if atype == 3:
                pw = (password or "").encode() + b"\x00"
                s.sendall(b"p" + struct.pack("!I", 4 + len(pw)) + pw)
        elif tag == "E":
            s.close()
            raise RuntimeError(f"AUTH_ERROR: {body.decode('utf-8', 'ignore')}")
        elif tag == "Z":
            return s


def pg_query(s: socket.socket, sql: str):
    payload = sql.encode() + b"\x00"
    s.sendall(b"Q" + struct.pack("!I", 4 + len(payload)) + payload)
    cols, rows, err, tag_out = [], [], None, None
    while True:
        tag, body = read_msg(s)
        if tag == "T":
            ncols = struct.unpack("!H", body[:2])[0]
            pos = 2
            cols = []
            for _ in range(ncols):
                end = body.index(b"\x00", pos)
                cols.append(body[pos:end].decode())
                pos = end + 1 + 18
        elif tag == "D":
            ncols = struct.unpack("!H", body[:2])[0]
            pos = 2
            row = []
            for _ in range(ncols):
                vlen = struct.unpack("!i", body[pos:pos + 4])[0]
                pos += 4
                if vlen == -1:
                    row.append(None)
                else:
                    row.append(body[pos:pos + vlen].decode())
                    pos += vlen
            rows.append(row)
        elif tag == "C":
            tag_out = body.rstrip(b"\x00").decode()
        elif tag == "E":
            err = body.decode("utf-8", "ignore")
        elif tag == "Z":
            return cols, rows, tag_out, err


def pg_copy_in(s: socket.socket, sql: str, chunks: list[bytes]):
    payload = sql.encode() + b"\x00"
    s.sendall(b"Q" + struct.pack("!I", 4 + len(payload)) + payload)
    tag, _ = read_msg(s)
    assert tag == "G", f"expected CopyInResponse 'G', got {tag!r}"
    for ch in chunks:
        s.sendall(b"d" + struct.pack("!I", 4 + len(ch)) + ch)
    s.sendall(b"c" + struct.pack("!I", 4))
    tag_out, err = None, None
    while True:
        t, body = read_msg(s)
        if t == "C":
            tag_out = body.rstrip(b"\x00").decode()
        elif t == "E":
            err = body.decode("utf-8", "ignore")
        elif t == "Z":
            return tag_out, err


def pg_ext_query(s: socket.socket, sql: str, params: list):
    p_body = b"\x00" + sql.encode() + b"\x00" + struct.pack("!H", len(params)) + b"".join(struct.pack("!I", 0) for _ in params)
    b_body = b"\x00\x00" + struct.pack("!HH", 0, len(params))
    for p in params:
        if p is None:
            b_body += struct.pack("!i", -1)
        else:
            pb = str(p).encode()
            b_body += struct.pack("!I", len(pb)) + pb
    b_body += struct.pack("!H", 0)
    d_body = b"P\x00"
    e_body = b"\x00" + struct.pack("!I", 0)
    wire = (
        b"P" + struct.pack("!I", 4 + len(p_body)) + p_body +
        b"B" + struct.pack("!I", 4 + len(b_body)) + b_body +
        b"D" + struct.pack("!I", 4 + len(d_body)) + d_body +
        b"E" + struct.pack("!I", 4 + len(e_body)) + e_body +
        b"S" + struct.pack("!I", 4)
    )
    s.sendall(wire)
    rows, err = [], None
    while True:
        tag, body = read_msg(s)
        if tag == "D":
            ncols = struct.unpack("!H", body[:2])[0]
            pos = 2
            row = []
            for _ in range(ncols):
                vlen = struct.unpack("!i", body[pos:pos + 4])[0]
                pos += 4
                if vlen == -1:
                    row.append(None)
                else:
                    row.append(body[pos:pos + vlen].decode())
                    pos += vlen
            rows.append(row)
        elif tag == "E":
            err = body.decode("utf-8", "ignore")
        elif tag == "Z":
            return rows, err


class MockS3State:
    def __init__(self):
        self.lock = threading.Lock()
        self.objects: dict[str, bytes] = {}
        self.puts = 0
        self.range_gets = 0


def start_mock_s3():
    state = MockS3State()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_PUT(self):
            clen = int(self.headers.get("Content-Length", "0"))
            data = self.rfile.read(clen)
            with state.lock:
                state.objects[self.path] = data
                state.puts += 1
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            with state.lock:
                data = state.objects.get(self.path)
            if data is None:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                lo_s, hi_s = rng[6:].split("-", 1)
                lo, hi = int(lo_s), int(hi_s)
                chunk = data[lo:hi + 1]
                with state.lock:
                    state.range_gets += 1
                self.send_response(206)
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        def do_DELETE(self):
            with state.lock:
                state.objects.pop(self.path, None)
            self.send_response(204)
            self.end_headers()

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port, state


def test_cluster_auth_sql_split_metrics(tmp: str):
    pg1, peer1, met1 = free_port(), free_port(), free_port()
    pg2, peer2 = free_port(), free_port()
    procs = []
    try:
        p1 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "n1"),
            "--pg-port", str(pg1), "--peer-port", str(peer1), "--metrics-port", str(met1),
            "--auth-user", "admin", "--auth-password", "topsecret", "--cluster-secret", "sec99",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p1)
        wait_port(pg1)
        wait_port(peer1)

        p2 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "n2"),
            "--pg-port", str(pg2), "--peer-port", str(peer2), "--join", f"127.0.0.1:{peer1}",
            "--auth-user", "admin", "--auth-password", "topsecret", "--cluster-secret", "sec99",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p2)
        wait_port(pg2)
        time.sleep(0.25)

        # Auth rejection + acceptance
        try:
            pg_connect(pg1, "admin", "badpw")
            raise AssertionError("expected auth rejection")
        except RuntimeError as e:
            assert "authentication failed" in str(e)
        c = pg_connect(pg1, "admin", "topsecret")

        # PeerAuth enforcement via CLI
        bad_cli = subprocess.run([BIN, "sql", "--addr", f"127.0.0.1:{peer1}", "--cluster-secret", "nope", "SHOW TOPOLOGY"], capture_output=True, text=True)
        assert bad_cli.returncode != 0 or "SELECT" not in bad_cli.stdout
        ok_cli = subprocess.run([BIN, "sql", "--addr", f"127.0.0.1:{peer1}", "--cluster-secret", "sec99", "SHOW TOPOLOGY"], capture_output=True, text=True)
        assert ok_cli.returncode == 0 and "SELECT" in ok_cli.stdout

        # Schema, NULL, clauses, index UPDATE/DELETE cleanup, JOIN, COPY, Extended Query
        for q in [
            "CREATE TABLE accounts (id BIGINT, tenant TEXT, active BOOL, score BIGINT, note TEXT) SHARD BY tenant",
            "INSERT INTO accounts VALUES (1, 'acme', true, 100, 'vip')",
            "INSERT INTO accounts VALUES (2, 'acme', false, 20, NULL)",
            "INSERT INTO accounts VALUES (3, 'zeta', true, 250, 'vip_plus')",
            "CREATE INDEX idx_note ON accounts (note)",
            "CREATE TABLE events (eid BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY tenant",
        ]:
            assert pg_query(c, q)[3] is None, q

        tag_cp, err_cp = pg_copy_in(c, "COPY events FROM STDIN WITH (FORMAT csv, HEADER true)", [
            b"eid,tenant,amt\n10,acme,300\n",
            b"11,zeta,700\n",
        ])
        assert err_cp is None and tag_cp == "COPY 2", (tag_cp, err_cp)

        # NULL wire encoding + ORDER BY/LIMIT/OFFSET + LIKE + JOIN + LEFT JOIN + CTE + CASE WHEN + expressions
        assert pg_query(c, "SELECT id, note FROM accounts WHERE note IS NULL")[1] == [["2", None]]
        assert pg_query(c, "SELECT id, score FROM accounts WHERE note LIKE 'vip%' ORDER BY score DESC LIMIT 1 OFFSET 0")[1] == [["3", "250"]]
        assert pg_query(c, "SELECT events.eid, accounts.id, events.amt FROM events JOIN accounts ON events.tenant = accounts.tenant WHERE accounts.active = true ORDER BY events.eid ASC")[1] == [["10", "1", "300"], ["11", "3", "700"]]
        assert pg_query(c, "WITH big AS (SELECT tenant, amt * 2 AS doubled, CASE WHEN amt >= 500 THEN 'hi' ELSE 'lo' END AS tier FROM events) SELECT accounts.id, COALESCE(big.tier, 'none') AS tier, COALESCE(big.doubled, 0) AS doubled FROM accounts LEFT JOIN big ON accounts.tenant = big.tenant WHERE accounts.id = 3")[1] == [["3", "hi", "1400"]]

        # Secondary index update cleanup + Composite multi-column index + multi-col ORDER BY
        assert pg_query(c, "UPDATE accounts SET note = 'gold' WHERE tenant = 'acme' AND id = 1")[3] is None
        assert pg_query(c, "SELECT id FROM accounts WHERE note = 'vip'")[1] == []
        assert pg_query(c, "SELECT id FROM accounts WHERE note = 'gold'")[1] == [["1"]]
        assert pg_query(c, "CREATE INDEX idx_t_score ON accounts (tenant, score)")[3] is None
        assert pg_query(c, "SELECT id FROM accounts WHERE tenant = 'acme' AND score BETWEEN 10 AND 150 ORDER BY score DESC, id ASC")[1] == [["1"], ["2"]]
        assert any("CompositeIndexRangeScan idx_t_score" in r[0] for r in pg_query(c, "EXPLAIN SELECT id FROM accounts WHERE tenant = 'acme' AND score >= 50")[1])

        # Extended Query + information_schema
        erows, eerr = pg_ext_query(c, "SELECT id, tenant FROM accounts WHERE id = $1", ["3"])
        assert eerr is None and erows == [["3", "zeta"]]
        assert len(pg_query(c, "SELECT * FROM information_schema.tables")[1]) == 2

        # RBAC role enforcement
        for q in [
            "CREATE ROLE analyst_ro",
            "CREATE USER bob PASSWORD 'bobpw' IN ROLE analyst_ro",
            "GRANT SELECT ON events TO analyst_ro",
        ]:
            assert pg_query(c, q)[3] is None
        c_bob = pg_connect(pg1, "bob", "bobpw")
        assert pg_query(c_bob, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]
        assert "permission denied" in (pg_query(c_bob, "INSERT INTO events VALUES (99, 'acme', 1)")[3] or "")
        assert "permission denied" in (pg_query(c_bob, "DROP TABLE events")[3] or "")
        c_bob.close()

        # Multi-entry-point verification directly against follower node2 (pg2)!
        # 1. Live RBAC sync: bob (created on node1) immediately authenticates & queries on node2
        c_bob2 = pg_connect(pg2, "bob", "bobpw")
        assert pg_query(c_bob2, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]
        c_bob2.close()
        # 2. Follower-to-leader RBAC DDL + multi-row ROW batch INSERT + follower ALTER TABLE forwarding
        c2 = pg_connect(pg2, "admin", "topsecret")
        assert pg_query(c2, "CREATE USER carol PASSWORD 'carolpw' IN ROLE analyst_ro")[3] is None
        r_b = pg_query(c2, "INSERT INTO accounts VALUES (10, 'acme', true, 10, 'batch1'), (11, 'zeta', true, 20, 'batch2')")
        assert r_b[3] is None, r_b
        r_a = pg_query(c2, "ALTER TABLE events SET (tier_eviction = 'lru')")
        assert r_a[3] is None, r_a
        c2.close()
        c_carol1 = pg_connect(pg1, "carol", "carolpw")
        assert pg_query(c_carol1, "SELECT COUNT(*) FROM events")[1] == [["2"]]
        c_carol1.close()
        assert pg_query(c, "SELECT id FROM accounts WHERE id IN (10, 11) ORDER BY id ASC")[1] == [["10"], ["11"]]

        # First-Committer-Wins WriteConflict across 2 live connections
        ca, cb = pg_connect(pg1, "admin", "topsecret"), pg_connect(pg1, "admin", "topsecret")
        assert pg_query(ca, "BEGIN")[3] is None and pg_query(cb, "BEGIN")[3] is None
        assert pg_query(ca, "UPDATE accounts SET score = 111 WHERE tenant = 'acme' AND id = 1")[3] is None
        assert pg_query(cb, "UPDATE accounts SET score = 222 WHERE tenant = 'acme' AND id = 1")[3] is None
        assert pg_query(cb, "COMMIT")[3] is None
        assert "WriteConflict" in (pg_query(ca, "COMMIT")[3] or "")
        ca.close()
        cb.close()

        # Columnar SPLIT TABLE migrates rows >= 'm' to node2
        _, _, sp_tag, sp_err = pg_query(c, "SPLIT TABLE events AT 'm' TO node2")
        assert sp_err is None and "SPLIT shard" in (sp_tag or "")
        assert pg_query(c, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]

        # Observability: EXPLAIN, SHOW METRICS, /healthz, /metrics
        assert any("SecondaryIndexScan" in r[0] for r in pg_query(c, "EXPLAIN SELECT * FROM accounts WHERE note = 'gold'")[1])
        assert len(pg_query(c, "SHOW METRICS")[1]) >= 5
        assert urllib.request.urlopen(f"http://127.0.0.1:{met1}/healthz", timeout=3).read().decode().strip() == "ok"
        prom = urllib.request.urlopen(f"http://127.0.0.1:{met1}/metrics", timeout=3).read().decode()
        assert "bloodsql_queries_total" in prom and "bloodsql_raft_term" in prom

        c.close()
        # Clean CLI shutdown via PeerAuth
        stop_r = subprocess.run([BIN, "stop", "--addr", f"127.0.0.1:{peer2}", "--cluster-secret", "sec99"], capture_output=True, text=True)
        assert stop_r.returncode == 0
        stop_r1 = subprocess.run([BIN, "stop", "--addr", f"127.0.0.1:{peer1}", "--cluster-secret", "sec99"], capture_output=True, text=True)
        assert stop_r1.returncode == 0
        print("[PASS] E2E Suite 1: 2-Node Cluster, Auth/RBAC, PeerAuth, COPY, ExtQuery, Phase 3 SQL, Split & /metrics")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3)
            except Exception:
                p.kill()


def test_real_http_s3_and_pitr_restore(tmp: str):
    srv, s3_port, s3_state = start_mock_s3()
    pg_port, peer_port = free_port(), free_port()
    src_dir = os.path.join(tmp, "s3_src")
    restored_dir = os.path.join(tmp, "s3_restored")
    proc = None
    try:
        proc = subprocess.Popen([
            BIN, "start", "--data", src_dir,
            "--pg-port", str(pg_port), "--peer-port", str(peer_port),
            "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
            "--s3-bucket", "testbkt", "--s3-region", "auto",
            "--s3-access-key", "ak", "--s3-secret-key", "sk", "--cache-mb", "16",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        wait_port(pg_port)
        c = pg_connect(pg_port)

        assert pg_query(c, "CREATE TABLE cold_ev (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR WITH (cold_only = true, cache_columns = false, part_rows = 4)")[3] is None
        assert pg_query(c, "INSERT INTO cold_ev VALUES (1, 'acme', 100), (2, 'acme', 200), (3, 'zeta', 300), (4, 'zeta', 400)")[3] is None
        assert s3_state.puts >= 2, f"expected S3 PUTs for cold_only part & manifest, got {s3_state.puts}"

        # First analytical query fetches column slices over real HTTP Range; second query hits RAM LRU cache!
        assert pg_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        r1 = s3_state.range_gets
        assert r1 >= 1, f"expected >= 1 HTTP Range GET, got {r1}"
        assert pg_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        assert s3_state.range_gets == r1, f"expected LRU cache hit (0 new Range GETs), got {s3_state.range_gets} vs {r1}"

        # WARM TABLE ... WHERE ... PIN pulls remote segment onto local disk (local_bytes > 0), UNPIN releases it back to R2!
        assert pg_query(c, "ALTER TABLE cold_ev SET (tier_eviction = 'lru')")[3] is None
        _, _, wtag, werr = pg_query(c, "WARM TABLE cold_ev WHERE tenant = 'acme' PIN")
        assert werr is None and "warmed=1 pinned=1" in (wtag or ""), (wtag, werr)
        st_warm = [r for r in pg_query(c, "SHOW STORAGE")[1] if r[0] == "cold_ev"][0]
        assert int(st_warm[6]) > 0 and int(st_warm[7]) == 0, f"expected local_bytes>0 after WARM PIN, got {st_warm}"
        assert pg_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        _, _, utag, uerr = pg_query(c, "UNPIN TABLE cold_ev WHERE tenant = 'acme'")
        assert uerr is None and "unpinned=1" in (utag or ""), (utag, uerr)
        st_unpin = [r for r in pg_query(c, "SHOW STORAGE")[1] if r[0] == "cold_ev"][0]
        assert int(st_unpin[6]) == 0 and int(st_unpin[7]) > 0, f"expected local_bytes==0 after UNPIN in cold_only, got {st_unpin}"

        # PITR Backup over HTTP S3 + CLI `bloodsql restore` into empty directory!
        _, _, btag, berr = pg_query(c, "BACKUP PITR")
        assert berr is None and "BACKUP PITR" in (btag or ""), (btag, berr)
        c.close()

        res_cli = subprocess.run([
            BIN, "restore", "--data", restored_dir,
            "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
            "--s3-bucket", "testbkt", "--s3-region", "auto",
            "--s3-access-key", "ak", "--s3-secret-key", "sk",
        ], capture_output=True, text=True)
        assert res_cli.returncode == 0 and "Restored" in res_cli.stdout, res_cli.stdout + res_cli.stderr
        assert os.path.exists(os.path.join(restored_dir, "schemas.bin"))
        print("[PASS] E2E Suite 2: Real HTTP ObjectStore.S3 (cold_only Range + LRU cache) & BACKUP PITR / bloodsql restore")
    finally:
        if proc:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
        srv.shutdown()


def test_parallel_node_shards4(tmp: str):
    pg_port = free_port()
    proc = None
    try:
        proc = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "par4"),
            "--pg-port", str(pg_port), "--shards", "4",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        wait_port(pg_port)
        c = pg_connect(pg_port)
        assert pg_query(c, "CREATE TABLE kv (id BIGINT, tenant TEXT, val BIGINT) SHARD BY tenant")[3] is None
        tag_cp, err_cp = pg_copy_in(c, "COPY kv FROM STDIN WITH (FORMAT csv)", [
            b"1,t0,10\n2,t1,20\n3,t2,30\n4,t3,40\n",
        ])
        assert err_cp is None and tag_cp == "COPY 4"
        assert pg_query(c, "SELECT COUNT(*), SUM(val) FROM kv")[1] == [["4", "100"]]
        c.close()
        print("[PASS] E2E Suite 3: ParallelNode (--shards 4) COPY FROM STDIN & Multi-Shard Aggregation")
    finally:
        if proc:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()


def test_presplit_hash_sharding_multi_primary_r2_and_ro_replica(tmp: str):
    srv, s3_port, s3_state = start_mock_s3()
    pg1, peer1 = free_port(), free_port()
    pg2, peer2 = free_port(), free_port()
    pg3, peer3 = free_port(), free_port()
    procs = []
    s3_args = [
        "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
        "--s3-bucket", "testbkt", "--s3-region", "auto",
        "--s3-access-key", "ak", "--s3-secret-key", "sk", "--cache-mb", "16",
    ]
    try:
        p1 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_n1"),
            "--pg-port", str(pg1), "--peer-port", str(peer1), *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p1)
        wait_port(pg1)
        wait_port(peer1)

        p2 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_n2"),
            "--pg-port", str(pg2), "--peer-port", str(peer2),
            "--join", f"127.0.0.1:{peer1}", *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p2)
        wait_port(pg2)
        wait_port(peer2)

        p3 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_ro"),
            "--pg-port", str(pg3), "--peer-port", str(peer3),
            "--follow", f"127.0.0.1:{peer1}", *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p3)
        wait_port(pg3)
        time.sleep(0.3)

        c1 = pg_connect(pg1)
        assert pg_query(
            c1,
            "CREATE TABLE hash_ev (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id) WITH (cold_only = true, cache_columns = false, part_rows = 4)",
        )[3] is None

        # Pre-split empty table into 4 shards evenly distributed across n1 & n2!
        _, _, ptag, perr = pg_query(c1, "PRESPLIT TABLE hash_ev INTO 4 SHARDS")
        assert perr is None and "PRESPLIT TABLE hash_ev (4 shards)" in (ptag or ""), (ptag, perr)

        _, topo_rows, _, topo_err = pg_query(c1, "SHOW TOPOLOGY")
        assert topo_err is None and len(topo_rows) == 4, topo_rows
        primaries = [r[3] for r in topo_rows]
        assert primaries.count("node1") == 2 and primaries.count("node2") == 2, primaries

        # EXPLAIN confirms HASH(id) single-shard pin
        _, exp_rows, _, exp_err = pg_query(c1, "EXPLAIN SELECT * FROM hash_ev WHERE id = 12")
        assert exp_err is None and any("SHARD BY=HASH(id)" in r[0] for r in exp_rows), exp_rows

        # Stream 24 sequential rows (id = 1..24, amt = 10..240, sum = 3000) via COPY FROM STDIN
        csv_lines = "".join(f"{i},t{i % 3},{i * 10}\n" for i in range(1, 25)).encode()
        tag_cp, err_cp = pg_copy_in(c1, "COPY hash_ev FROM STDIN WITH (FORMAT csv)", [csv_lines])
        assert err_cp is None and tag_cp == "COPY 24", (tag_cp, err_cp)

        # Flush tail buffers on all primaries so 100% of rows are published as cold_only parts in R2
        assert pg_query(c1, "FLUSH TABLE hash_ev")[3] is None

        # Verify BOTH Primary nodes wrote collision-free node-scoped objects to mock S3!
        with s3_state.lock:
            keys = sorted(s3_state.objects.keys())
        n1_bcols = [k for k in keys if "/hash_ev/n1/" in k and k.endswith(".bcol")]
        n2_bcols = [k for k in keys if "/hash_ev/n2/" in k and k.endswith(".bcol")]
        assert len(n1_bcols) >= 1 and len(n2_bcols) >= 1, f"expected both n1 & n2 scoped .bcol parts, got {keys}"
        assert any("/hash_ev/n1/col_manifest.bin" in k for k in keys), keys
        assert any("/hash_ev/n2/col_manifest.bin" in k for k in keys), keys

        # Primary distributed scatter-gather aggregation matches exact global totals
        assert pg_query(c1, "SELECT COUNT(*), SUM(amt) FROM hash_ev")[1] == [["24", "3000"]]

        # Cluster-wide admin introspection: SHOW NODES, SHOW SEGMENTS, SHOW CONFIG
        _, node_rows, _, nerr = pg_query(c1, "SHOW NODES")
        assert nerr is None and len(node_rows) == 3, (node_rows, nerr)
        assert all(r[3] == "online" for r in node_rows), node_rows
        _, seg_rows, _, serr = pg_query(c1, "SHOW SEGMENTS FOR hash_ev")
        assert serr is None and len(seg_rows) >= 2, (seg_rows, serr)
        seg_nodes = {r[0] for r in seg_rows}
        assert "node1" in seg_nodes and "node2" in seg_nodes, seg_rows
        _, cfg_rows, _, cerr = pg_query(c1, "SHOW CONFIG FOR hash_ev")
        assert cerr is None and any(r[1] == "shard_by" and r[2] == "HASH(id)" for r in cfg_rows), (cfg_rows, cerr)
        _, tbl_rows, _, terr = pg_query(c1, "SHOW TABLES")
        assert terr is None and len(tbl_rows) == 1, (tbl_rows, terr)
        assert tbl_rows[0][0] == "hash_ev" and tbl_rows[0][1] == "COLUMNAR" and tbl_rows[0][4] == "24" and int(tbl_rows[0][6]) >= 2, tbl_rows
        assert tbl_rows[0][11].endswith("x") and tbl_rows[0][12].endswith("%"), tbl_rows
        _, col_rows, _, col_err = pg_query(c1, "SHOW COLUMNS FOR hash_ev")
        assert col_err is None and len(col_rows) == 3, (col_rows, col_err)
        col_map = {r[1]: r for r in col_rows}
        assert col_map["id"][2] == "BIGINT" and col_map["id"][3] == "delta+zigzag+zstd" and col_map["id"][10] == "1" and col_map["id"][11] == "24", col_map
        assert col_map["tenant"][2] == "TEXT" and col_map["tenant"][3] == "dict+rle+zstd", col_map
        assert col_map["amt"][10] == "10" and col_map["amt"][11] == "240", col_map
        c1.close()

        # Stateless Read-Only Replica automatically refreshes BOTH n1 & n2 scopes directly from R2!
        c3 = pg_connect(pg3)
        deadline = time.time() + 3.0
        got_ro = None
        while time.time() < deadline:
            _, ro_rows, _, ro_err = pg_query(c3, "SELECT COUNT(*), SUM(amt) FROM hash_ev")
            if ro_err is None and ro_rows == [["24", "3000"]]:
                got_ro = ro_rows
                break
            time.sleep(0.1)
        assert got_ro == [["24", "3000"]], f"RO replica did not converge from multi-primary R2 scopes: last={ro_rows!r}"
        c3.close()
        print("[PASS] E2E Suite 4: SHARD BY HASH + PRESPLIT TABLE + Multi-Primary Node-Scoped R2 + Stateless RO Replica")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3)
            except Exception:
                p.kill()
        srv.shutdown()


def main():
    assert os.path.exists(BIN), f"build ./bloodsql first: {BIN}"
    tmp = tempfile.mkdtemp(prefix="bloodsql_e2e_")
    try:
        test_cluster_auth_sql_split_metrics(tmp)
        test_real_http_s3_and_pitr_restore(tmp)
        test_parallel_node_shards4(tmp)
        test_presplit_hash_sharding_multi_primary_r2_and_ro_replica(tmp)
        print("\nALL PERMANENT E2E & MOCK-S3 REGRESSION SUITES PASSED!")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
