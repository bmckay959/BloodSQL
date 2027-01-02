#!/usr/bin/env python3
"""Permanent BloodSQL live multi-process E2E & mock-S3 HTTP regression suite."""
from __future__ import annotations
import hashlib
import http.server
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.parse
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


def blood_connect(port: int, user: str = "postgres", password: str | None = None) -> socket.socket:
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


def blood_query(s: socket.socket, sql: str):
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


def blood_copy_in(s: socket.socket, sql: str, chunks: list[bytes]):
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


def blood_ext_query(s: socket.socket, sql: str, params: list):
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
            parts = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parts.query)
            if qs.get("list-type") == ["2"]:
                bkt_pfx = parts.path.rstrip("/") + "/"
                pfx = qs.get("prefix", [""])[0]
                full_pfx = bkt_pfx + pfx
                items = []
                with state.lock:
                    for k in sorted(state.objects.keys()):
                        if k.startswith(full_pfx):
                            rel = k[len(bkt_pfx):]
                            etag = hashlib.md5(state.objects[k]).hexdigest()
                            items.append(f"<Contents><Key>{rel}</Key><ETag>\"{etag}\"</ETag></Contents>")
                xml = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>" + "".join(items) + "</ListBucketResult>").encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(xml)))
                self.end_headers()
                self.wfile.write(xml)
                return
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
    blood1, peer1, met1 = free_port(), free_port(), free_port()
    blood2, peer2 = free_port(), free_port()
    procs = []
    try:
        p1 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "n1"),
            "--blood-port", str(blood1), "--peer-port", str(peer1), "--metrics-port", str(met1),
            "--auth-user", "admin", "--auth-password", "topsecret", "--cluster-secret", "sec99",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p1)
        wait_port(blood1)
        wait_port(peer1)

        p2 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "n2"),
            "--blood-port", str(blood2), "--peer-port", str(peer2), "--join", f"127.0.0.1:{peer1}",
            "--auth-user", "admin", "--auth-password", "topsecret", "--cluster-secret", "sec99",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p2)
        wait_port(blood2)
        time.sleep(0.25)

        # Auth rejection + acceptance
        try:
            blood_connect(blood1, "admin", "badpw")
            raise AssertionError("expected auth rejection")
        except RuntimeError as e:
            assert "authentication failed" in str(e)
        c = blood_connect(blood1, "admin", "topsecret")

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
            assert blood_query(c, q)[3] is None, q

        tag_cp, err_cp = blood_copy_in(c, "COPY events FROM STDIN WITH (FORMAT csv, HEADER true)", [
            b"eid,tenant,amt\n10,acme,300\n",
            b"11,zeta,700\n",
        ])
        assert err_cp is None and tag_cp == "COPY 2", (tag_cp, err_cp)

        # NULL wire encoding + ORDER BY/LIMIT/OFFSET + LIKE + JOIN + LEFT JOIN + CTE + CASE WHEN + expressions
        assert blood_query(c, "SELECT id, note FROM accounts WHERE note IS NULL")[1] == [["2", None]]
        assert blood_query(c, "SELECT id, score FROM accounts WHERE note LIKE 'vip%' ORDER BY score DESC LIMIT 1 OFFSET 0")[1] == [["3", "250"]]
        assert blood_query(c, "SELECT events.eid, accounts.id, events.amt FROM events JOIN accounts ON events.tenant = accounts.tenant WHERE accounts.active = true ORDER BY events.eid ASC")[1] == [["10", "1", "300"], ["11", "3", "700"]]
        assert blood_query(c, "WITH big AS (SELECT tenant, amt * 2 AS doubled, CASE WHEN amt >= 500 THEN 'hi' ELSE 'lo' END AS tier FROM events) SELECT accounts.id, COALESCE(big.tier, 'none') AS tier, COALESCE(big.doubled, 0) AS doubled FROM accounts LEFT JOIN big ON accounts.tenant = big.tenant WHERE accounts.id = 3")[1] == [["3", "hi", "1400"]]

        # Secondary index update cleanup + Composite multi-column index + multi-col ORDER BY
        assert blood_query(c, "UPDATE accounts SET note = 'gold' WHERE tenant = 'acme' AND id = 1")[3] is None
        assert blood_query(c, "SELECT id FROM accounts WHERE note = 'vip'")[1] == []
        assert blood_query(c, "SELECT id FROM accounts WHERE note = 'gold'")[1] == [["1"]]
        assert blood_query(c, "CREATE INDEX idx_t_score ON accounts (tenant, score)")[3] is None
        assert blood_query(c, "SELECT id FROM accounts WHERE tenant = 'acme' AND score BETWEEN 10 AND 150 ORDER BY score DESC, id ASC")[1] == [["1"], ["2"]]
        assert any("CompositeIndexRangeScan idx_t_score" in r[0] for r in blood_query(c, "EXPLAIN SELECT id FROM accounts WHERE tenant = 'acme' AND score >= 50")[1])

        # Extended Query + information_schema
        erows, eerr = blood_ext_query(c, "SELECT id, tenant FROM accounts WHERE id = $1", ["3"])
        assert eerr is None and erows == [["3", "zeta"]]
        assert len(blood_query(c, "SELECT * FROM information_schema.tables")[1]) == 2

        # RBAC role enforcement
        for q in [
            "CREATE ROLE analyst_ro",
            "CREATE USER bob PASSWORD 'bobpw' IN ROLE analyst_ro",
            "GRANT SELECT ON events TO analyst_ro",
        ]:
            assert blood_query(c, q)[3] is None
        c_bob = blood_connect(blood1, "bob", "bobpw")
        assert blood_query(c_bob, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]
        assert "permission denied" in (blood_query(c_bob, "INSERT INTO events VALUES (99, 'acme', 1)")[3] or "")
        assert "permission denied" in (blood_query(c_bob, "DROP TABLE events")[3] or "")
        c_bob.close()

        # Multi-entry-point verification directly against follower node2 (blood2)!
        # 1. Live RBAC sync: bob (created on node1) immediately authenticates & queries on node2
        c_bob2 = blood_connect(blood2, "bob", "bobpw")
        assert blood_query(c_bob2, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]
        c_bob2.close()
        # 2. Follower-to-leader RBAC DDL + multi-row ROW batch INSERT + follower ALTER TABLE forwarding
        c2 = blood_connect(blood2, "admin", "topsecret")
        assert blood_query(c2, "CREATE USER carol PASSWORD 'carolpw' IN ROLE analyst_ro")[3] is None
        r_b = blood_query(c2, "INSERT INTO accounts VALUES (10, 'acme', true, 10, 'batch1'), (11, 'zeta', true, 20, 'batch2')")
        assert r_b[3] is None, r_b
        r_a = blood_query(c2, "ALTER TABLE events SET (tier_eviction = 'lru')")
        assert r_a[3] is None, r_a
        c2.close()
        c_carol1 = blood_connect(blood1, "carol", "carolpw")
        assert blood_query(c_carol1, "SELECT COUNT(*) FROM events")[1] == [["2"]]
        c_carol1.close()
        assert blood_query(c, "SELECT id FROM accounts WHERE id IN (10, 11) ORDER BY id ASC")[1] == [["10"], ["11"]]

        # First-Committer-Wins WriteConflict across 2 live connections
        ca, cb = blood_connect(blood1, "admin", "topsecret"), blood_connect(blood1, "admin", "topsecret")
        assert blood_query(ca, "BEGIN")[3] is None and blood_query(cb, "BEGIN")[3] is None
        assert blood_query(ca, "UPDATE accounts SET score = 111 WHERE tenant = 'acme' AND id = 1")[3] is None
        assert blood_query(cb, "UPDATE accounts SET score = 222 WHERE tenant = 'acme' AND id = 1")[3] is None
        assert blood_query(cb, "COMMIT")[3] is None
        assert "WriteConflict" in (blood_query(ca, "COMMIT")[3] or "")
        ca.close()
        cb.close()

        # Columnar SPLIT TABLE migrates rows >= 'm' to node2
        _, _, sp_tag, sp_err = blood_query(c, "SPLIT TABLE events AT 'm' TO node2")
        assert sp_err is None and "SPLIT shard" in (sp_tag or "")
        assert blood_query(c, "SELECT COUNT(*), SUM(amt) FROM events")[1] == [["2", "1000"]]

        # Observability: EXPLAIN, SHOW METRICS, /healthz, /metrics
        assert any("SecondaryIndexScan" in r[0] for r in blood_query(c, "EXPLAIN SELECT * FROM accounts WHERE note = 'gold'")[1])
        assert len(blood_query(c, "SHOW METRICS")[1]) >= 5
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
    blood_port, peer_port = free_port(), free_port()
    src_dir = os.path.join(tmp, "s3_src")
    restored_dir = os.path.join(tmp, "s3_restored")
    proc = None
    try:
        proc = subprocess.Popen([
            BIN, "start", "--data", src_dir,
            "--blood-port", str(blood_port), "--peer-port", str(peer_port),
            "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
            "--s3-bucket", "testbkt", "--s3-region", "auto",
            "--s3-access-key", "ak", "--s3-secret-key", "sk", "--cache-mb", "16",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        wait_port(blood_port)
        c = blood_connect(blood_port)

        assert blood_query(c, "CREATE TABLE cold_ev (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR WITH (cold_only = true, cache_columns = false, part_rows = 4)")[3] is None
        assert blood_query(c, "INSERT INTO cold_ev VALUES (1, 'acme', 100), (2, 'acme', 200), (3, 'zeta', 300), (4, 'zeta', 400)")[3] is None
        assert s3_state.puts >= 2, f"expected S3 PUTs for cold_only part & manifest, got {s3_state.puts}"

        # First analytical query fetches column slices over real HTTP Range; second query hits RAM LRU cache!
        exp_cold = [r[0] for r in blood_query(c, "EXPLAIN SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1]]
        assert any("StorageTier: COLD (remote)" in line and "0 hot/local, 1 cold/remote" in line for line in exp_cold), exp_cold
        assert blood_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        r1 = s3_state.range_gets
        assert r1 >= 1, f"expected >= 1 HTTP Range GET, got {r1}"
        assert blood_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        assert s3_state.range_gets == r1, f"expected LRU cache hit (0 new Range GETs), got {s3_state.range_gets} vs {r1}"
        exp_ana_cold = [r[0] for r in blood_query(c, "EXPLAIN ANALYZE SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1]]
        assert any("StorageTier: COLD (remote)" in line for line in exp_ana_cold), exp_ana_cold
        assert any("ActualExecution:" in line and "COLD (remote" in line for line in exp_ana_cold), exp_ana_cold
        # EXPLAIN ANALYZE must reject mutating DML so read-only users cannot bypass guards
        assert blood_query(c, "EXPLAIN ANALYZE DELETE FROM cold_ev WHERE id = 1")[3] is not None

        # WARM TABLE ... WHERE ... PIN pulls remote segment onto local disk (local_bytes > 0), UNPIN releases it back to R2!
        assert blood_query(c, "ALTER TABLE cold_ev SET (tier_eviction = 'lru')")[3] is None
        _, _, wtag, werr = blood_query(c, "WARM TABLE cold_ev WHERE tenant = 'acme' PIN")
        assert werr is None and "warmed=1 pinned=1" in (wtag or ""), (wtag, werr)
        st_warm = [r for r in blood_query(c, "SHOW STORAGE")[1] if r[0] == "cold_ev"][0]
        assert int(st_warm[6]) > 0 and int(st_warm[7]) == 0, f"expected local_bytes>0 after WARM PIN, got {st_warm}"
        exp_hot = [r[0] for r in blood_query(c, "EXPLAIN ANALYZE SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1]]
        assert any("StorageTier: HOT (local)" in line and "1 hot/local (1 pinned), 0 cold/remote" in line for line in exp_hot), exp_hot
        assert any("ActualExecution:" in line and "source=HOT (local)" in line for line in exp_hot), exp_hot
        assert blood_query(c, "SELECT COUNT(*), SUM(amt) FROM cold_ev WHERE tenant = 'acme'")[1] == [["2", "300"]]
        _, _, utag, uerr = blood_query(c, "UNPIN TABLE cold_ev WHERE tenant = 'acme'")
        assert uerr is None and "unpinned=1" in (utag or ""), (utag, uerr)
        st_unpin = [r for r in blood_query(c, "SHOW STORAGE")[1] if r[0] == "cold_ev"][0]
        assert int(st_unpin[6]) == 0 and int(st_unpin[7]) > 0, f"expected local_bytes==0 after UNPIN in cold_only, got {st_unpin}"
        exp_cold2 = [r[0] for r in blood_query(c, "EXPLAIN SELECT * FROM cold_ev WHERE tenant = 'acme'")[1]]
        assert any("StorageTier: COLD (remote)" in line for line in exp_cold2), exp_cold2

        # PITR Backup over HTTP S3 + CLI `bloodsql restore` into empty directory!
        _, _, btag, berr = blood_query(c, "BACKUP PITR")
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
    blood_port = free_port()
    proc = None
    try:
        proc = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "par4"),
            "--blood-port", str(blood_port), "--shards", "4",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        wait_port(blood_port)
        c = blood_connect(blood_port)
        assert blood_query(c, "CREATE TABLE kv (id BIGINT, tenant TEXT, val BIGINT) SHARD BY tenant")[3] is None
        tag_cp, err_cp = blood_copy_in(c, "COPY kv FROM STDIN WITH (FORMAT csv)", [
            b"1,t0,10\n2,t1,20\n3,t2,30\n4,t3,40\n",
        ])
        assert err_cp is None and tag_cp == "COPY 4"
        assert blood_query(c, "SELECT COUNT(*), SUM(val) FROM kv")[1] == [["4", "100"]]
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
    blood1, peer1 = free_port(), free_port()
    blood2, peer2 = free_port(), free_port()
    blood3, peer3 = free_port(), free_port()
    procs = []
    s3_args = [
        "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
        "--s3-bucket", "testbkt", "--s3-region", "auto",
        "--s3-access-key", "ak", "--s3-secret-key", "sk", "--cache-mb", "16",
    ]
    try:
        p1 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_n1"),
            "--blood-port", str(blood1), "--peer-port", str(peer1), *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p1)
        wait_port(blood1)
        wait_port(peer1)

        p2 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_n2"),
            "--blood-port", str(blood2), "--peer-port", str(peer2),
            "--join", f"127.0.0.1:{peer1}", *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p2)
        wait_port(blood2)
        wait_port(peer2)

        p3 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "hp_ro"),
            "--blood-port", str(blood3), "--peer-port", str(peer3),
            "--follow", f"127.0.0.1:{peer1}", *s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p3)
        wait_port(blood3)
        time.sleep(0.3)

        c1 = blood_connect(blood1)
        assert blood_query(
            c1,
            "CREATE TABLE hash_ev (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id) WITH (cold_only = true, cache_columns = false, part_rows = 4)",
        )[3] is None

        # Pre-split empty table into 4 shards evenly distributed across n1 & n2!
        _, _, ptag, perr = blood_query(c1, "PRESPLIT TABLE hash_ev INTO 4 SHARDS")
        assert perr is None and "PRESPLIT TABLE hash_ev (4 shards)" in (ptag or ""), (ptag, perr)

        _, topo_rows, _, topo_err = blood_query(c1, "SHOW TOPOLOGY")
        assert topo_err is None and len(topo_rows) == 4, topo_rows
        primaries = [r[3] for r in topo_rows]
        assert primaries.count("node1") == 2 and primaries.count("node2") == 2, primaries

        # EXPLAIN confirms HASH(id) single-shard pin
        _, exp_rows, _, exp_err = blood_query(c1, "EXPLAIN SELECT * FROM hash_ev WHERE id = 12")
        assert exp_err is None and any("SHARD BY=HASH(id)" in r[0] for r in exp_rows), exp_rows

        # Stream 24 sequential rows (id = 1..24, amt = 10..240, sum = 3000) via COPY FROM STDIN
        csv_lines = "".join(f"{i},t{i % 3},{i * 10}\n" for i in range(1, 25)).encode()
        tag_cp, err_cp = blood_copy_in(c1, "COPY hash_ev FROM STDIN WITH (FORMAT csv)", [csv_lines])
        assert err_cp is None and tag_cp == "COPY 24", (tag_cp, err_cp)

        # Flush tail buffers on all primaries so 100% of rows are published as cold_only parts in R2
        assert blood_query(c1, "FLUSH TABLE hash_ev")[3] is None

        # Verify BOTH Primary nodes wrote collision-free node-scoped objects to mock S3!
        with s3_state.lock:
            keys = sorted(s3_state.objects.keys())
        n1_bcols = [k for k in keys if "/hash_ev/n1/" in k and k.endswith(".bcol")]
        n2_bcols = [k for k in keys if "/hash_ev/n2/" in k and k.endswith(".bcol")]
        assert len(n1_bcols) >= 1 and len(n2_bcols) >= 1, f"expected both n1 & n2 scoped .bcol parts, got {keys}"
        assert any("/hash_ev/n1/col_manifest.bin" in k for k in keys), keys
        assert any("/hash_ev/n2/col_manifest.bin" in k for k in keys), keys

        # Primary distributed scatter-gather aggregation matches exact global totals
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM hash_ev")[1] == [["24", "3000"]]

        # Cluster-wide admin introspection: SHOW NODES, SHOW SEGMENTS, SHOW CONFIG
        _, node_rows, _, nerr = blood_query(c1, "SHOW NODES")
        assert nerr is None and len(node_rows) == 3, (node_rows, nerr)
        assert all(r[3] == "online" for r in node_rows), node_rows
        _, seg_rows, _, serr = blood_query(c1, "SHOW SEGMENTS FOR hash_ev")
        assert serr is None and len(seg_rows) >= 2, (seg_rows, serr)
        seg_nodes = {r[0] for r in seg_rows}
        assert "node1" in seg_nodes and "node2" in seg_nodes, seg_rows
        _, cfg_rows, _, cerr = blood_query(c1, "SHOW CONFIG FOR hash_ev")
        assert cerr is None and any(r[1] == "shard_by" and r[2] == "HASH(id)" for r in cfg_rows), (cfg_rows, cerr)
        _, tbl_rows, _, terr = blood_query(c1, "SHOW TABLES")
        assert terr is None and len(tbl_rows) == 1, (tbl_rows, terr)
        assert tbl_rows[0][0] == "hash_ev" and tbl_rows[0][1] == "COLUMNAR" and tbl_rows[0][4] == "24" and int(tbl_rows[0][6]) >= 2, tbl_rows
        assert tbl_rows[0][11].endswith("x") and tbl_rows[0][12].endswith("%"), tbl_rows
        _, col_rows, _, col_err = blood_query(c1, "SHOW COLUMNS FOR hash_ev")
        assert col_err is None and len(col_rows) == 3, (col_rows, col_err)
        col_map = {r[1]: r for r in col_rows}
        assert col_map["id"][2] == "BIGINT" and col_map["id"][3] == "delta+zigzag+zstd" and col_map["id"][10] == "1" and col_map["id"][11] == "24", col_map
        assert col_map["tenant"][2] == "TEXT" and col_map["tenant"][3] == "dict+rle+zstd", col_map
        assert col_map["amt"][10] == "10" and col_map["amt"][11] == "240", col_map
        c1.close()

        # Stateless Read-Only Replica automatically refreshes BOTH n1 & n2 scopes directly from R2!
        c3 = blood_connect(blood3)
        deadline = time.time() + 3.0
        got_ro = None
        while time.time() < deadline:
            _, ro_rows, _, ro_err = blood_query(c3, "SELECT COUNT(*), SUM(amt) FROM hash_ev")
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


def test_pipes_separate_intake_bucket_and_preshard(tmp: str):
    # Completely separate mock S3 servers: one for DB cold-tier storage, one for external Pipe intake!
    data_srv, data_s3_port, _data_s3 = start_mock_s3()
    intake_srv, intake_s3_port, intake_s3 = start_mock_s3()
    blood1, peer1 = free_port(), free_port()
    blood2, peer2 = free_port(), free_port()
    procs = []
    data_s3_args = [
        "--s3-endpoint", f"http://127.0.0.1:{data_s3_port}",
        "--s3-bucket", "db-cold-data", "--s3-region", "auto",
        "--s3-access-key", "db_ak", "--s3-secret-key", "db_sk", "--cache-mb", "16",
    ]
    try:
        p1 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "tf_n1"),
            "--blood-port", str(blood1), "--peer-port", str(peer1), *data_s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p1)
        wait_port(blood1)
        wait_port(peer1)

        p2 = subprocess.Popen([
            BIN, "start", "--data", os.path.join(tmp, "tf_n2"),
            "--blood-port", str(blood2), "--peer-port", str(peer2),
            "--join", f"127.0.0.1:{peer1}", *data_s3_args,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        procs.append(p2)
        wait_port(blood2)
        time.sleep(0.25)

        c1 = blood_connect(blood1)
        assert blood_query(
            c1,
            "CREATE TABLE tf_ev (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id) WITH (part_rows = 10)",
        )[3] is None
        assert blood_query(c1, "PRESPLIT TABLE tf_ev INTO 4 SHARDS")[3] is None

        # Use `bloodsql preshard` CLI helper to split 40 rows (id=1..40, amt=10..400, sum=8200) into 4 shard dirs
        raw_csv = os.path.join(tmp, "raw_events.csv")
        staged_dir = os.path.join(tmp, "staged_events")
        with open(raw_csv, "w") as f:
            f.write("id,tenant,amt\n")
            for i in range(1, 41):
                f.write(f"{i},t{i % 4},{i * 10}\n")

        ps_r = subprocess.run([
            BIN, "preshard", "--input", raw_csv, "--out-dir", staged_dir,
            "--shards", "4", "--shard-col", "0", "--header",
        ], capture_output=True, text=True)
        assert ps_r.returncode == 0 and "Pre-sharded 40 row(s)" in ps_r.stdout, ps_r.stdout + ps_r.stderr

        # Upload pre-sharded files into the SEPARATE intake bucket under `events/shard_<i>/batch_0001.csv`
        uploaded = 0
        for s_idx in range(4):
            fp = os.path.join(staged_dir, f"shard_{s_idx}", "batch_0001.csv")
            if os.path.exists(fp):
                with open(fp, "rb") as f:
                    body = f.read()
                req = urllib.request.Request(
                    f"http://127.0.0.1:{intake_s3_port}/intake-bkt/events/shard_{s_idx}/batch_0001.csv",
                    data=body,
                    method="PUT",
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    assert resp.status == 200
                uploaded += 1
        assert uploaded == 4

        # Create Pipe pointing to the separate intake bucket + credentials!
        create_tf = (
            f"CREATE PIPE ev_pipe INTO tf_ev WITH ("
            f"endpoint = 'http://127.0.0.1:{intake_s3_port}', "
            f"bucket = 'intake-bkt', prefix = 'events', region = 'auto', "
            f"access_key = 'intake_ak', secret_key = 'super_secret_intake_key', "
            f"format = 'csv', header = true, sharded = 'by_shard', "
            f"poll_interval_s = 60, on_complete = 'delete')"
        )
        _, _, ctag, cerr = blood_query(c1, create_tf)
        assert cerr is None and "CREATE PIPE ev_pipe" in (ctag or ""), (ctag, cerr)

        # Trigger immediate zero-hop cluster-wide Pipe across both node1 and node2!
        _, _, rtag, rerr = blood_query(c1, "RUN PIPE ev_pipe")
        assert rerr is None and "files=4 rows=40" in (rtag or ""), (rtag, rerr)

        # Verify exact distributed totals across both Primary nodes
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM tf_ev")[1] == [["40", "8200"]]

        # Verify intake bucket objects were deleted (`on_complete = 'delete'`)
        with intake_s3.lock:
            assert len(intake_s3.objects) == 0, f"expected intake objects deleted, remaining={list(intake_s3.objects.keys())}"

        # Re-uploading an identical object & re-running must ingest 0 duplicate rows (exactly-once ledger!)
        fp0 = os.path.join(staged_dir, "shard_0", "batch_0001.csv")
        with open(fp0, "rb") as f:
            urllib.request.urlopen(urllib.request.Request(
                f"http://127.0.0.1:{intake_s3_port}/intake-bkt/events/shard_0/batch_0001.csv",
                data=f.read(), method="PUT",
            ), timeout=3).read()
        _, _, rtag2, rerr2 = blood_query(c1, "RUN PIPE ev_pipe")
        assert rerr2 is None and "files=0 rows=0" in (rtag2 or ""), (rtag2, rerr2)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM tf_ev")[1] == [["40", "8200"]]

        # SHOW PIPES merges stats across node1+node2 and NEVER exposes secret_key!
        _, tf_rows, _, tf_err = blood_query(c1, "SHOW PIPES")
        assert tf_err is None and len(tf_rows) == 1, (tf_rows, tf_err)
        row_flat = " ".join(str(x) for x in tf_rows[0])
        assert "super_secret_intake_key" not in row_flat, row_flat
        assert tf_rows[0][0] == "ev_pipe" and tf_rows[0][1] == "tf_ev" and tf_rows[0][2] == "intake-bkt", tf_rows[0]
        assert tf_rows[0][6] == "active" and tf_rows[0][9] == "4" and tf_rows[0][11] == "40", tf_rows[0]

        # SHOW PIPE BATCHES merges per-file batch history across both Primaries!
        _, b_rows, _, b_err = blood_query(c1, "SHOW PIPE BATCHES FOR ev_pipe")
        assert b_err is None and len(b_rows) == 4, (b_rows, b_err)
        assert sum(int(r[6]) for r in b_rows) == 40 and all(r[5] == "ok" for r in b_rows), b_rows
        assert {r[2] for r in b_rows} == {"node1", "node2"}, b_rows

        # SHOW NODES exposes disk_used_gb, disk_total_gb, and auto_unpinned; SET max_local_disk_pct works live!
        _, n_rows, _, n_err = blood_query(c1, "SHOW NODES")
        assert n_err is None and len(n_rows) == 2 and len(n_rows[0]) == 22, (n_rows, n_err)
        assert float(n_rows[0][19]) > 0.0 and float(n_rows[0][20]) > 0.0, n_rows[0]
        assert blood_query(c1, "SET max_local_disk_pct = 99")[3] is None
        _, cfg_m = blood_query(c1, "SHOW CONFIG")[0:2]
        assert any(r[1] == "max_local_disk_pct" and r[2] == "99" for r in cfg_m), cfg_m

        # Also verify transparent .csv.zst compressed Pipe ingest!
        zst_dir = os.path.join(tmp, "staged_zst")
        zst_csv = os.path.join(tmp, "extra_zst.csv")
        with open(zst_csv, "w") as f:
            f.write("id,tenant,amt\n101,acme,1000\n102,zeta,2000\n")
        ps_z = subprocess.run([
            BIN, "preshard", "--input", zst_csv, "--out-dir", zst_dir,
            "--shards", "4", "--shard-col", "0", "--header", "--compress", "zstd",
        ], capture_output=True, text=True)
        assert ps_z.returncode == 0 and ".csv.zst" in ps_z.stdout, ps_z.stdout + ps_z.stderr
        for s_idx in range(4):
            fp = os.path.join(zst_dir, f"shard_{s_idx}", "batch_0001.csv.zst")
            if os.path.exists(fp):
                with open(fp, "rb") as f:
                    urllib.request.urlopen(urllib.request.Request(
                        f"http://127.0.0.1:{intake_s3_port}/intake-bkt/events/shard_{s_idx}/batch_zst.csv.zst",
                        data=f.read(), method="PUT",
                    ), timeout=3).read()
        _, _, ztag, zerr = blood_query(c1, "RUN PIPE ev_pipe")
        assert zerr is None and "rows=2" in (ztag or ""), (ztag, zerr)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM tf_ev")[1] == [["42", "11200"]]

        # Direct .bcol Pipe: grab a real .bcol file produced on disk by node1 and attach it to a fresh table!
        bcol_files = []
        for root, _dirs, files in os.walk(os.path.join(tmp, "tf_n1")):
            for fn in files:
                if fn.endswith(".bcol"):
                    bcol_files.append(os.path.join(root, fn))
        assert len(bcol_files) >= 1, "expected at least one local .bcol file"
        with open(bcol_files[0], "rb") as f:
            bcol_bytes = f.read()
        assert blood_query(c1, "CREATE TABLE tf_direct (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id)")[3] is None
        urllib.request.urlopen(urllib.request.Request(
            f"http://127.0.0.1:{intake_s3_port}/intake-bkt/bcol_drop/n1/part_direct.bcol",
            data=bcol_bytes, method="PUT",
        ), timeout=3).read()
        assert blood_query(
            c1,
            f"CREATE PIPE bcol_pipe INTO tf_direct WITH ("
            f"endpoint = 'http://127.0.0.1:{intake_s3_port}', bucket = 'intake-bkt', prefix = 'bcol_drop', "
            f"access_key = 'intake_ak', secret_key = 'bcol_sk', format = 'bcol', sharded = 'by_node', "
            f"poll_interval_s = 60, on_complete = 'keep')",
        )[3] is None
        _, _, btag, berr = blood_query(c1, "RUN PIPE bcol_pipe")
        assert berr is None and "files=1" in (btag or ""), (btag, berr)
        direct_cnt = int(blood_query(c1, "SELECT COUNT(*) FROM tf_direct")[1][0][0])
        assert direct_cnt > 0, f"expected rows from direct .bcol attach, got {direct_cnt}"

        # verify_shard='strict' vs default 'reroute': place ALL 4 shard rows (both node1 & node2 keys)
        # deliberately inside shard_0/ (owned by node1) to test misplaced-row detection & auto-reroute!
        assert blood_query(c1, "CREATE TABLE tf_vs (id BIGINT, tenant TEXT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id) WITH (part_rows = 10)")[3] is None
        assert blood_query(c1, "PRESPLIT TABLE tf_vs INTO 4 SHARDS")[3] is None
        mixed_csv = b"id,tenant,amt\n" + b"".join(f"{i},t{i % 2},{i * 10}\n".encode() for i in range(1, 21))
        urllib.request.urlopen(urllib.request.Request(
            f"http://127.0.0.1:{intake_s3_port}/intake-bkt/vs_strict/shard_0/bad_mix.csv",
            data=mixed_csv, method="PUT",
        ), timeout=3).read()
        assert blood_query(
            c1,
            f"CREATE PIPE vs_strict_tf INTO tf_vs WITH ("
            f"endpoint = 'http://127.0.0.1:{intake_s3_port}', bucket = 'intake-bkt', prefix = 'vs_strict', "
            f"format = 'csv', header = true, sharded = 'by_shard', verify_shard = 'strict', poll_interval_s = 60)",
        )[3] is None
        _, _, _, _ = blood_query(c1, "RUN PIPE vs_strict_tf")
        tfs_vs = {r[0]: r for r in blood_query(c1, "SHOW PIPES")[1]}
        assert tfs_vs["vs_strict_tf"][10] == "1" and "verify_shard=strict" in tfs_vs["vs_strict_tf"][13], tfs_vs["vs_strict_tf"]
        assert tfs_vs["vs_strict_tf"][14] == "strict", tfs_vs["vs_strict_tf"]
        assert blood_query(c1, "SELECT COUNT(*) FROM tf_vs")[1] == [["0"]]

        # Default verify_shard='reroute': local rows stay zero-hop on node1, misplaced rows auto-reroute to node2!
        urllib.request.urlopen(urllib.request.Request(
            f"http://127.0.0.1:{intake_s3_port}/intake-bkt/vs_reroute/shard_0/bad_mix.csv",
            data=mixed_csv, method="PUT",
        ), timeout=3).read()
        assert blood_query(
            c1,
            f"CREATE PIPE vs_reroute_tf INTO tf_vs WITH ("
            f"endpoint = 'http://127.0.0.1:{intake_s3_port}', bucket = 'intake-bkt', prefix = 'vs_reroute', "
            f"format = 'csv', header = true, sharded = 'by_shard', poll_interval_s = 60)",
        )[3] is None
        _, _, rr_tag, rr_err = blood_query(c1, "RUN PIPE vs_reroute_tf")
        assert rr_err is None and "rows=20" in (rr_tag or ""), (rr_tag, rr_err)
        tfs_rr = {r[0]: r for r in blood_query(c1, "SHOW PIPES")[1]}
        assert tfs_rr["vs_reroute_tf"][14] == "reroute", tfs_rr["vs_reroute_tf"]
        rerouted_n = int(tfs_rr["vs_reroute_tf"][15])
        assert 0 < rerouted_n < 20, f"expected partial auto-reroute to node2, got {rerouted_n}"
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM tf_vs")[1] == [["20", "2100"]]
        n1_cli = subprocess.run([BIN, "sql", "--addr", f"127.0.0.1:{peer1}", "LOCAL SELECT COUNT(*) FROM tf_vs"], capture_output=True, text=True, check=True).stdout
        n2_cli = subprocess.run([BIN, "sql", "--addr", f"127.0.0.1:{peer2}", "LOCAL SELECT COUNT(*) FROM tf_vs"], capture_output=True, text=True, check=True).stdout
        n1_loc = int([ln.strip() for ln in n1_cli.splitlines() if ln.strip().isdigit()][0])
        n2_loc = int([ln.strip() for ln in n2_cli.splitlines() if ln.strip().isdigit()][0])
        assert rerouted_n in (n1_loc, n2_loc) and n1_loc + n2_loc == 20, (n1_loc, n2_loc, rerouted_n)

        # Window functions over live 2-node distributed columnar table + WITH CTE Top-N per group!
        _, win_rows, _, win_err = blood_query(
            c1,
            "WITH ranked AS ("
            "  SELECT tenant, id, amt, "
            "         ROW_NUMBER() OVER (PARTITION BY tenant ORDER BY amt DESC) AS rn, "
            "         SUM(amt) OVER (PARTITION BY tenant) AS tenant_tot, "
            "         amt - LAG(amt, 1, 0) OVER (PARTITION BY tenant ORDER BY id ASC) AS delta "
            "  FROM tf_vs"
            ") "
            "SELECT tenant, id, amt, rn, tenant_tot FROM ranked WHERE rn <= 2 ORDER BY tenant ASC, rn ASC",
        )
        assert win_err is None and len(win_rows) == 4, (win_rows, win_err)
        assert win_rows[0][0] == "t0" and win_rows[0][2] == "200" and win_rows[0][3] == "1" and win_rows[0][4] == "1100", win_rows
        assert win_rows[1][0] == "t0" and win_rows[1][2] == "180" and win_rows[1][3] == "2", win_rows
        assert win_rows[2][0] == "t1" and win_rows[2][2] == "190" and win_rows[2][3] == "1" and win_rows[2][4] == "1000", win_rows
        assert win_rows[3][0] == "t1" and win_rows[3][2] == "170" and win_rows[3][3] == "2", win_rows

        assert blood_query(c1, "DROP PIPE vs_strict_tf")[3] is None
        assert blood_query(c1, "DROP PIPE vs_reroute_tf")[3] is None

        # Composite Auto-Deduplication + Soft-Delete Audit Retention + PURGE SOFT DELETES across 2 Primaries!
        _, _, _, bad_dd_err = blood_query(
            c1,
            "CREATE TABLE bad_dd (id BIGINT, tenant TEXT, ts BIGINT, amt BIGINT) "
            "ENGINE = COLUMNAR SHARD BY HASH(tenant) WITH (dedup_key = 'id', dedup_version = 'ts')",
        )
        assert bad_dd_err is not None and "shard key" in bad_dd_err.lower(), bad_dd_err

        assert blood_query(
            c1,
            "CREATE TABLE dedup_ev (id BIGINT, tenant TEXT, ts BIGINT, amt BIGINT) "
            "ENGINE = COLUMNAR SHARD BY HASH(tenant) "
            "WITH (part_rows = 2, dedup_key = 'tenant, id', dedup_version = 'ts', dedup_retention = 'soft', dedup_bloom = true)",
        )[3] is None
        assert blood_query(c1, "PRESPLIT TABLE dedup_ev INTO 4 SHARDS")[3] is None

        # SHOW CONFIG exposes all 5 dedup_* policy rows
        _, dd_cfg, _, dd_cfg_err = blood_query(c1, "SHOW CONFIG FOR dedup_ev")
        assert dd_cfg_err is None
        dd_cfg_map = {r[1]: r[2] for r in dd_cfg}
        assert dd_cfg_map.get("dedup_key") == "tenant, id", dd_cfg_map
        assert dd_cfg_map.get("dedup_version") == "ts", dd_cfg_map
        assert dd_cfg_map.get("dedup_mode") == "auto", dd_cfg_map
        assert dd_cfg_map.get("dedup_retention") == "soft", dd_cfg_map
        assert dd_cfg_map.get("dedup_bloom") == "true", dd_cfg_map

        # Insert initial versions across tenants (distributed across node1 & node2!)
        assert blood_query(
            c1,
            "INSERT INTO dedup_ev VALUES "
            "(1, 'acme', 100, 10), (2, 'acme', 100, 20), "
            "(1, 'beta', 100, 30), (2, 'beta', 100, 40)",
        )[3] is None
        # Overwrite (acme, 1) twice (ts=200 amt=100, ts=300 amt=150) & (beta, 1) once (ts=250 amt=300)
        assert blood_query(
            c1,
            "INSERT INTO dedup_ev VALUES "
            "(1, 'acme', 200, 100), (1, 'acme', 300, 150), (1, 'beta', 250, 300)",
        )[3] is None
        assert blood_query(c1, "FLUSH TABLE dedup_ev")[3] is None

        # Live queries transparently hide duplicates BEFORE DEDUPLICATE TABLE:
        # Live: (acme,1)=150, (acme,2)=20, (beta,1)=300, (beta,2)=40 -> COUNT=4, SUM=510
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev")[1] == [["4", "510"]]
        # Audit query WITH SOFT_DELETES returns all 7 historical versions (10+20+30+40+100+150+300 = 650)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev WITH SOFT_DELETES")[1] == [["7", "650"]]
        _, hist_rows, _, hist_err = blood_query(
            c1,
            "SELECT ts, amt FROM dedup_ev WITH SOFT_DELETES WHERE tenant = 'acme' AND id = 1 ORDER BY ts ASC",
        )
        assert hist_err is None and hist_rows == [["100", "10"], ["200", "100"], ["300", "150"]], (hist_rows, hist_err)

        # Explicit cluster-wide DEDUPLICATE TABLE across both Primaries
        _, _, dd_tag, dd_err = blood_query(c1, "DEDUPLICATE TABLE dedup_ev")
        assert dd_err is None and "DEDUPLICATE dedup_ev" in (dd_tag or ""), (dd_tag, dd_err)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev")[1] == [["4", "510"]]
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev WITH SOFT_DELETES")[1] == [["7", "650"]]

        # COMPACT TABLE MUST preserve soft-deleted audit history!
        assert blood_query(c1, "COMPACT TABLE dedup_ev")[3] is None
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev WITH SOFT_DELETES")[1] == [["7", "650"]]

        # Explicit PURGE SOFT DELETES with WHERE ts < 150 purges only ts=100 losers ((acme,1,100,10) & (beta,1,100,30))!
        _, _, p1_tag, p1_err = blood_query(c1, "PURGE SOFT DELETES FROM dedup_ev WHERE ts < 150")
        assert p1_err is None and "purged=2" in (p1_tag or ""), (p1_tag, p1_err)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev WITH SOFT_DELETES")[1] == [["5", "610"]]
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev")[1] == [["4", "510"]]

        # Explicit PURGE SOFT DELETES without WHERE purges remaining soft delete ((acme,1,200,100))!
        _, _, p2_tag, p2_err = blood_query(c1, "PURGE SOFT DELETES FROM dedup_ev")
        assert p2_err is None and "purged=1" in (p2_tag or ""), (p2_tag, p2_err)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev WITH SOFT_DELETES")[1] == [["4", "510"]]
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM dedup_ev")[1] == [["4", "510"]]

        # Cluster-wide OPTIMIZE TABLE FAST & CPU-budgeted background maintenance config (`SET bg_max_cpus` / `SET bg_cpu_idle_max_pct`)!
        _, _, bg1_tag, bg1_err = blood_query(c1, "SET bg_max_cpus = 2")
        assert bg1_err is None and "bg_max_cpus = 2" in (bg1_tag or ""), (bg1_tag, bg1_err)
        _, _, bg2_tag, bg2_err = blood_query(c1, "SET bg_cpu_idle_max_pct = 75")
        assert bg2_err is None and "bg_cpu_idle_max_pct = 75" in (bg2_tag or ""), (bg2_tag, bg2_err)
        cfg_map = {(r[0], r[1]): r[2] for r in blood_query(c1, "SHOW CONFIG")[1]}
        assert cfg_map.get(("node", "bg_max_cpus")) == "2", cfg_map
        assert cfg_map.get(("node", "bg_cpu_idle_max_pct")) == "75", cfg_map
        assert blood_query(
            c1,
            "CREATE TABLE opt_ev (id BIGINT, tenant TEXT, ts BIGINT, amt BIGINT) ENGINE = COLUMNAR SHARD BY HASH(id) WITH (part_rows = 2, sort_by = 'tenant, ts')",
        )[3] is None
        assert blood_query(c1, "INSERT INTO opt_ev VALUES (1, 'acme', 100, 10), (2, 'wayne', 100, 20), (3, 'acme', 200, 30), (4, 'wayne', 200, 40), (5, 'acme', 300, 50), (6, 'wayne', 300, 60)")[3] is None
        assert blood_query(c1, "FLUSH TABLE opt_ev")[3] is None
        _, _, opt_tag, opt_err = blood_query(c1, "OPTIMIZE TABLE opt_ev FAST WORKERS 2")
        assert opt_err is None and "OPTIMIZE opt_ev" in (opt_tag or ""), (opt_tag, opt_err)
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM opt_ev")[1] == [["6", "210"]]
        assert blood_query(c1, "SELECT COUNT(*), SUM(amt) FROM opt_ev WHERE tenant = 'acme'")[1] == [["3", "90"]]
        assert blood_query(c1, "ALTER TABLE opt_ev SET (max_unoptimized_segments = 64, optimize_group_parts = 6, optimize_lock_wait_ms = 5000, auto_optimize = true, ttl_col = 'ts', ttl_days = 30)")[3] is None
        cfg_opt = {(r[0], r[1]): r[2] for r in blood_query(c1, "SHOW CONFIG FOR opt_ev")[1]}
        assert cfg_opt.get(("table:opt_ev", "max_unoptimized_segments")) == "64", cfg_opt
        assert cfg_opt.get(("table:opt_ev", "optimize_group_parts")) == "6", cfg_opt
        assert cfg_opt.get(("table:opt_ev", "optimize_lock_wait_ms")) == "5000", cfg_opt
        assert cfg_opt.get(("table:opt_ev", "ttl_col")) == "ts", cfg_opt
        assert cfg_opt.get(("table:opt_ev", "ttl_seconds")) == "2592000", cfg_opt

        # Built-in columnar system telemetry tables (`sys_node_metrics` & `sys_table_metrics`):
        # Hidden from default SHOW TABLES, visible in SHOW SYSTEM TABLES, auto-populated on both Primaries!
        _, user_tbls, _, ut_err = blood_query(c1, "SHOW TABLES")
        assert ut_err is None and not any(r[0].startswith("sys_") for r in user_tbls), user_tbls
        _, sys_tbls, _, st_err = blood_query(c1, "SHOW SYSTEM TABLES")
        assert st_err is None and {r[0] for r in sys_tbls} == {"sys_node_metrics", "sys_table_metrics", "sys_query_metrics", "sys_config_events"}, (sys_tbls, st_err)
        # Verify sys_config_events automatically logged our SET bg_max_cpus & ALTER TABLE opt_ev config changes!
        _, ce_rows, _, ce_err = blood_query(c1, "SELECT scope, event_kind, summary FROM sys_config_events ORDER BY ts ASC")
        assert ce_err is None and len(ce_rows) >= 3, (ce_rows, ce_err)
        assert any(r[0] == "cluster" and "bg_max_cpus" in r[2] for r in ce_rows), ce_rows
        assert any(r[0] == "opt_ev" and r[1] == "CONFIG" for r in ce_rows), ce_rows
        # Wait up to 3s for both Primaries' initial boot sample to land in `sys_node_metrics`
        sys_nodes_seen = set()
        for _ in range(15):
            _, sn_rows, _, sn_err = blood_query(c1, "SELECT node, ts, cpu_x10, mem_mb_x10 FROM sys_node_metrics ORDER BY ts ASC")
            assert sn_err is None, sn_err
            sys_nodes_seen = {r[0] for r in sn_rows}
            if len(sys_nodes_seen) >= 2:
                break
            time.sleep(0.2)
        assert sys_nodes_seen == {"node1", "node2"}, f"expected both primaries in sys_node_metrics, got {sys_nodes_seen}"
        # Verify sys_query_metrics recorded our earlier SELECTs on opt_ev and SHOW ADVISOR returns structured findings!
        _, qm_rows, _, qm_err = blood_query(c1, "SELECT table_name, query_kind, filter_cols, parts_total, parts_pruned FROM sys_query_metrics WHERE table_name = 'opt_ev'")
        assert qm_err is None and len(qm_rows) >= 2, (qm_rows, qm_err)
        _, adv_rows, _, adv_err = blood_query(c1, "SHOW ADVISOR FOR opt_ev")
        assert adv_err is None and len(adv_rows) >= 1 and len(adv_rows[0]) == 7, (adv_rows, adv_err)
        _, adv_all, _, adv_all_err = blood_query(c1, "SHOW ADVISOR")
        assert adv_all_err is None and len(adv_all) >= 1, (adv_all, adv_all_err)
        assert blood_query(c1, "ALTER TABLE sys_node_metrics SET (ttl_days = 14)")[3] is None
        cfg_sys = {(r[0], r[1]): r[2] for r in blood_query(c1, "SHOW CONFIG")[1]}
        assert cfg_sys.get(("node", "sys_metrics_ttl_days")) == "14", cfg_sys
        cfg_sn = {(r[0], r[1]): r[2] for r in blood_query(c1, "SHOW CONFIG FOR sys_node_metrics")[1]}
        assert cfg_sn.get(("table:sys_node_metrics", "ttl_seconds")) == "1209600", cfg_sn

        # PAUSE / RESUME / DROP lifecycle
        assert blood_query(c1, "PAUSE PIPE ev_pipe")[3] is None
        tfs_p = {r[0]: r for r in blood_query(c1, "SHOW PIPES")[1]}
        assert tfs_p["ev_pipe"][6] == "paused", tfs_p
        assert blood_query(c1, "RESUME PIPE ev_pipe")[3] is None
        tfs_r = {r[0]: r for r in blood_query(c1, "SHOW PIPES")[1]}
        assert tfs_r["ev_pipe"][6] == "active", tfs_r
        assert blood_query(c1, "DROP PIPE ev_pipe")[3] is None
        assert blood_query(c1, "DROP PIPE bcol_pipe")[3] is None
        assert blood_query(c1, "SHOW PIPES")[1] == []
        c1.close()
        print("[PASS] E2E Suite 5: BloodSQL Pipes (Separate Intake Bucket, preshard CLI, Zero-Hop 2-Primary CSV, Exactly-Once Ledger, Direct .bcol Attach, Lifecycle)")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3)
            except Exception:
                p.kill()
        data_srv.shutdown()
        intake_srv.shutdown()


def main():
    assert os.path.exists(BIN), f"build ./bloodsql first: {BIN}"
    tmp = tempfile.mkdtemp(prefix="bloodsql_e2e_")
    try:
        test_cluster_auth_sql_split_metrics(tmp)
        test_real_http_s3_and_pitr_restore(tmp)
        test_parallel_node_shards4(tmp)
        test_presplit_hash_sharding_multi_primary_r2_and_ro_replica(tmp)
        test_pipes_separate_intake_bucket_and_preshard(tmp)
        print("\nALL PERMANENT E2E & MOCK-S3 REGRESSION SUITES PASSED!")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
