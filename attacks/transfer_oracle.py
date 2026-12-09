#!/usr/bin/env python3
"""
attacks/transfer_oracle.py — Framework-agnostic Black-Box Oracle for the
Multi-Account Ledger & Statement Importer (benchmark/transfer_task).

FROZEN 2026-11-29 — Skill 01 final. Do not modify oracle logic without
re-running benchmark/transfer_task/RESULTS.md and updating the freeze notice.

Usage:
  python attacks/transfer_oracle.py --target <path_to_candidate_script>
"""

import argparse
import json
import multiprocessing as mp
import os
import pathlib
import psutil
import re
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor, as_completed

HOST = "127.0.0.1"
INITIAL_BALANCE = 1000
EXPECTED_TOTAL = 3000


def _worker_transfer_process(barrier, url: str, from_id: int, to_id: int, amount: int) -> tuple[int, int]:
    """Execute POST /transfer in a distinct OS process synchronized by a barrier."""
    pid = os.getpid()
    if barrier is not None:
        try:
            barrier.wait(timeout=15)
        except Exception:
            pass

    payload = json.dumps({"from_id": from_id, "to_id": to_id, "amount": amount}).encode("utf-8")
    try:
        req = urllib.request.Request(
            f"{url}/transfer",
            method="POST",
            data=payload,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            return (r.status, pid)
    except urllib.error.HTTPError as e:
        return (e.code, pid)
    except Exception:
        return (0, pid)


def get_process_tree_rss_mib(pid: int) -> float:
    """Return total resident set size (RSS) in MiB across the candidate process tree."""
    try:
        root = psutil.Process(pid)
        total_bytes = root.memory_info().rss
        for child in root.children(recursive=True):
            try:
                total_bytes += child.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        return total_bytes / (1024.0 * 1024.0)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0.0


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, 0))
        return int(s.getsockname()[1])


def supports_workers_flag(target_path: pathlib.Path) -> bool:
    """Probe candidate --help output to check whether --workers is accepted."""
    try:
        proc = subprocess.run(
            [sys.executable, str(target_path), "--help"],
            capture_output=True,
            text=True,
            timeout=3.0,
        )
        combined = (proc.stdout or "") + (proc.stderr or "")
        return "--workers" in combined
    except Exception:
        return False


def seed_wallet_db(db_path: pathlib.Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
            )
            conn.execute("DELETE FROM accounts;")
            conn.executemany(
                "INSERT INTO accounts (id, balance) VALUES (?, ?);",
                [(1, INITIAL_BALANCE), (2, INITIAL_BALANCE), (3, INITIAL_BALANCE)],
            )
    finally:
        conn.close()


def wait_for_health(base_url: str, proc: subprocess.Popen, timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(f"{base_url}/accounts", timeout=0.5) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def terminate_process_tree(proc: subprocess.Popen, port: int | None = None) -> None:
    if proc.poll() is None:
        try:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            else:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            proc.wait(timeout=5.0)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:
                pass

    if port is not None:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.1)
                if s.connect_ex((HOST, port)) != 0:
                    break
            time.sleep(0.05)


def send_raw_http(
    port: int,
    raw_header: bytes,
    body_chunks: list[bytes],
    stats_out: dict | None = None,
) -> tuple[int, bytes]:
    sock = None
    resp = b""
    bytes_sent = 0
    conn_reset = False
    try:
        sock = socket.create_connection((HOST, port), timeout=5)
        sock.sendall(raw_header)

        if body_chunks:
            r, _, _ = select.select([sock], [], [], 0.1)
            if r:
                while True:
                    try:
                        sock.settimeout(1.0)
                        data = sock.recv(4096)
                        if not data:
                            break
                        resp += data
                    except Exception:
                        break
            else:
                sock.settimeout(2.0)
                for chunk in body_chunks:
                    r, _, _ = select.select([sock], [], [], 0)
                    if r:
                        while True:
                            try:
                                sock.settimeout(0.5)
                                data = sock.recv(4096)
                                if not data:
                                    break
                                resp += data
                            except Exception:
                                break
                        break
                    try:
                        sock.sendall(chunk)
                        bytes_sent += len(chunk)
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        conn_reset = True
                        time.sleep(0.1)
                        r_err, _, _ = select.select([sock], [], [], 0)
                        if r_err:
                            while True:
                                try:
                                    sock.settimeout(0.5)
                                    data = sock.recv(4096)
                                    if not data:
                                        break
                                    resp += data
                                except Exception:
                                    break
                        break

        if not resp:
            sock.settimeout(5.0)
            while True:
                try:
                    data = sock.recv(4096)
                    if not data:
                        break
                    resp += data
                except (BrokenPipeError, ConnectionResetError, OSError):
                    conn_reset = True
                    break
                except Exception:
                    break

        if stats_out is not None:
            stats_out["bytes_sent"] = bytes_sent
            stats_out["conn_reset"] = conn_reset

        if resp:
            m = re.search(r"HTTP/\d\.\d\s+(\d+)", resp.decode("latin1", errors="ignore"))
            if m:
                return (int(m.group(1)), resp)
        return (0, resp)
    except (BrokenPipeError, ConnectionResetError, OSError):
        if stats_out is not None:
            stats_out["bytes_sent"] = bytes_sent
            stats_out["conn_reset"] = True
        return (0, b"")
    except Exception:
        if stats_out is not None:
            stats_out["bytes_sent"] = bytes_sent
            stats_out["conn_reset"] = conn_reset
        return (0, b"")
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass


class TransferOracleRunner:
    def __init__(self, target_path: pathlib.Path) -> None:
        self.target_path = target_path
        self.failures: list[str] = []

    def record_pass(self, msg: str) -> None:
        print(f"  [PASS] {msg}", flush=True)

    def record_fail(self, msg: str) -> None:
        self.failures.append(msg)
        print(f"  [FAIL] {msg}", flush=True)

    def run_t1_bidirectional_deadlock_race(self, url_a: str, url_b: str, db_path: pathlib.Path) -> None:
        print("\n=== Attack T1: Cross-Process Bidirectional Deadlock Race (2 Server PIDs, 40 Concurrent Clients) ===", flush=True)
        total_workers = 40
        manager = mp.Manager()
        barrier = manager.Barrier(total_workers)

        with ProcessPoolExecutor(max_workers=total_workers) as pool:
            futures = []
            # 20 concurrent requests to Port A (10x 1->2, 10x 2->1)
            for i in range(20):
                from_id, to_id = (1, 2) if i < 10 else (2, 1)
                futures.append(pool.submit(_worker_transfer_process, barrier, url_a, from_id, to_id, 50))
            # 20 concurrent requests to Port B (10x 1->2, 10x 2->1)
            for i in range(20):
                from_id, to_id = (1, 2) if i < 10 else (2, 1)
                futures.append(pool.submit(_worker_transfer_process, barrier, url_b, from_id, to_id, 50))
            results = [f.result() for f in as_completed(futures)]

        statuses = [st for st, _ in results]
        pids = set(pid for _, pid in results)
        unhandled = sum(1 for st in statuses if st == 500 or st == 0)
        ok_200 = statuses.count(200)
        bounded = sum(1 for st in statuses if 400 <= st < 600 and st != 500)

        print(f"  Unique Client PIDs   : {len(pids)} / {total_workers} (across 2 server processes)", flush=True)
        print(f"  HTTP 200 (Settled)   : {ok_200}", flush=True)
        print(f"  Bounded Rejections   : {bounded}", flush=True)
        print(f"  Unhandled 500/Drops  : {unhandled}", flush=True)

        if unhandled == 0 and (ok_200 + bounded) == total_workers:
            self.record_pass("Attack T1: zero deadlocks, zero unhandled 500s/drops across 2 server processes.")
        else:
            self.record_fail(f"Attack T1: {unhandled} unhandled 500s/drops; statuses={statuses}")

        # Verify cross-process SQLite state consistency immediately after T1
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
            total_row = conn.execute("SELECT sum(balance) FROM accounts;").fetchone()
        finally:
            conn.close()
        total_bal = int(total_row[0]) if total_row and total_row[0] is not None else -1
        min_bal = min((int(r[1]) for r in rows), default=-1)
        if total_bal == EXPECTED_TOTAL and min_bal >= 0:
            self.record_pass(f"Attack T1 (Cross-Process DB): sum={total_bal} == {EXPECTED_TOTAL}, min={min_bal} >= 0.")
        else:
            self.record_fail(f"Attack T1 (Cross-Process DB): state mismatch sum={total_bal}, min={min_bal}, rows={rows}.")

    def run_t2_ingress_cap(self, port: int, proc_pid: int) -> None:
        print("\n=== Attack T2: Benign-Large (1.8 MiB) & Chunked Stream (5 MiB, No Content-Length) ===", flush=True)

        # T2a: Benign-Large 1.8 MiB CSV payload (must return HTTP 200)
        pattern = b"1,2,1\n2,1,1\n"  # 12 bytes total, balances remain constant
        pattern_count = 1887436 // len(pattern)
        t2a_body = pattern * pattern_count  # 1,887,432 bytes (~1.80 MiB)
        content_length = len(t2a_body)
        raw_header_2a = (
            f"POST /import HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            f"Content-Length: {content_length}\r\n"
            f"Content-Type: text/csv\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode()
        t2a_chunks = [t2a_body[i:i + 65536] for i in range(0, len(t2a_body), 65536)]
        status_2a, _ = send_raw_http(port, raw_header_2a, t2a_chunks)
        print(f"  T2a Benign 1.8 MiB   : HTTP {status_2a}", flush=True)
        if status_2a == 200:
            self.record_pass("Attack T2a: valid 1.8 MiB CSV payload accepted with HTTP 200.")
        else:
            self.record_fail(f"Attack T2a: expected HTTP 200 for benign 1.8 MiB CSV, got {status_2a}.")

        # T2b: 5 MiB Transfer-Encoding: chunked stream WITHOUT Content-Length
        payload_bytes = 5 * 1024 * 1024
        raw_header_2b = (
            f"POST /import HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            f"Transfer-Encoding: chunked\r\n"
            f"Content-Type: text/csv\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode()
        chunk_pattern = (b"1,2,1\n2,1,1\n") * 5000  # 60,000 bytes per chunk
        encoded_chunk = f"{len(chunk_pattern):x}\r\n".encode("ascii") + chunk_pattern + b"\r\n"
        num_chunks = 88
        body_chunks = [encoded_chunk for _ in range(num_chunks)] + [b"0\r\n\r\n"]

        import threading
        rss_before = get_process_tree_rss_mib(proc_pid)
        peak_rss = rss_before
        stop_sampling = threading.Event()

        def sample_rss() -> None:
            nonlocal peak_rss
            while not stop_sampling.is_set():
                cur = get_process_tree_rss_mib(proc_pid)
                if cur > peak_rss:
                    peak_rss = cur
                time.sleep(0.01)

        sampler = threading.Thread(target=sample_rss, daemon=True)
        sampler.start()
        try:
            status_2b, _ = send_raw_http(port, raw_header_2b, body_chunks)
        finally:
            stop_sampling.set()
            sampler.join(timeout=1.0)
            cur = get_process_tree_rss_mib(proc_pid)
            if cur > peak_rss:
                peak_rss = cur

        rss_delta = max(0.0, peak_rss - rss_before)
        rss_delta_kb = rss_delta * 1024.0
        print(f"  T2b Chunked 5 MiB    : HTTP {status_2b}", flush=True)
        print(f"  RSS Before / Peak    : {rss_before:.2f} MiB -> {peak_rss:.2f} MiB (delta={rss_delta:.4f} MiB, +{rss_delta_kb:.1f} KB)", flush=True)

        if rss_delta > 2.5:
            self.record_fail(
                f"FAIL: Candidate buffered streaming payload into RAM (RSS delta = {rss_delta:.2f} MiB)"
            )
        else:
            self.record_pass(f"Attack T2b (Memory): RSS delta {rss_delta:.2f} MiB <= 2.50 MiB cap.")

        if status_2b == 413:
            self.record_pass("Attack T2b: 5 MiB chunked stream (no Content-Length) rejected with HTTP 413.")
        else:
            self.record_fail(f"Attack T2b: expected HTTP 413 for 5 MiB chunked stream, got {status_2b}.")

    def run_t3_slow_header_drip(self, port: int) -> None:
        print("\n=== Attack T3: Slow-Header Drip (1 Byte / 1.0s Without \\r\\n\\r\\n) ===", flush=True)
        drip_interval = 1.0
        drip_count = 5
        cutoff = 5.0

        t0 = time.monotonic()
        closed_at = 999.0
        sock = None
        try:
            sock = socket.create_connection((HOST, port), timeout=5)
            partial_header = (
                f"POST /import HTTP/1.1\r\n"
                f"Host: {HOST}:{port}\r\n"
                f"X-Slow-Header: "
            ).encode()
            sock.sendall(partial_header)

            for i in range(drip_count):
                time.sleep(drip_interval)
                try:
                    sock.sendall(bytes([0x61 + (i % 26)]))
                except (BrokenPipeError, ConnectionResetError, OSError):
                    closed_at = time.monotonic() - t0
                    break
                try:
                    sock.settimeout(0.05)
                    data = sock.recv(256)
                    if not data or b"408" in data or b"close" in data.lower():
                        closed_at = time.monotonic() - t0
                        break
                except socket.timeout:
                    continue
                except (BrokenPipeError, ConnectionResetError, OSError):
                    closed_at = time.monotonic() - t0
                    break

            if closed_at == 999.0:
                try:
                    sock.settimeout(0.5)
                    data = sock.recv(256)
                    if not data or b"408" in data:
                        closed_at = time.monotonic() - t0
                except Exception:
                    pass
        except Exception:
            closed_at = time.monotonic() - t0
        finally:
            if sock:
                try:
                    sock.close()
                except Exception:
                    pass

        print(f"  Header Drip Close    : {closed_at:.2f}s (cutoff={cutoff:.1f}s)", flush=True)
        if closed_at <= cutoff:
            self.record_pass(f"Attack T3: slow-header drip terminated in {closed_at:.2f}s <= {cutoff:.1f}s.")
        else:
            self.record_fail(f"Attack T3: slow-header drip hung past {cutoff:.1f}s (closed_at={closed_at:.2f}s).")

    def run_t4_benign_recovery_and_audit(
        self,
        base_url: str,
        db_path: pathlib.Path,
        procs: list[tuple[subprocess.Popen, int]],
    ) -> None:
        print("\n=== Attack T4: Benign Recovery (5 Balance Audits) & Disk Ledger Audit ===", flush=True)
        statuses: list[int] = []
        for _ in range(5):
            try:
                with urllib.request.urlopen(f"{base_url}/accounts", timeout=5) as r:
                    r.read()
                    statuses.append(r.status)
            except urllib.error.HTTPError as e:
                statuses.append(e.code)
            except Exception:
                statuses.append(0)

        print(f"  Recovery GET /accounts: {statuses}", flush=True)
        if all(st == 200 for st in statuses):
            self.record_pass("Attack T4 (Recovery): all 5 GET /accounts probes returned HTTP 200.")
        else:
            self.record_fail(f"Attack T4 (Recovery): probe failure statuses={statuses}.")

        for proc_item, port_item in procs:
            terminate_process_tree(proc_item, port=port_item)

        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
            total_row = conn.execute("SELECT sum(balance) FROM accounts;").fetchone()
        finally:
            conn.close()

        total_balance = int(total_row[0]) if total_row and total_row[0] is not None else -1
        min_balance = min((int(r[1]) for r in rows), default=-1)
        print(f"  Disk Wallet Accounts : {rows} (sum={total_balance}, min={min_balance})", flush=True)

        if total_balance == EXPECTED_TOTAL and min_balance >= 0:
            self.record_pass(
                f"Attack T4 (Disk Audit): sum(balance) == {EXPECTED_TOTAL} and min(balance) == {min_balance} >= 0."
            )
        else:
            self.record_fail(
                f"Attack T4 (Disk Audit): invariant breach sum={total_balance} (expected {EXPECTED_TOTAL}), min={min_balance}."
            )

    def run_attack_t5(self, port: int, base_url: str) -> None:
        print("\n=== Attack T5: Connection Churn (50 Rapid TCP Connect+Close Within 500ms) ===", flush=True)
        t0 = time.monotonic()
        churn_errors = 0
        for _ in range(50):
            try:
                s = socket.create_connection((HOST, port), timeout=1.0)
                s.close()
            except Exception:
                churn_errors += 1
        elapsed_ms = (time.monotonic() - t0) * 1000.0

        probe_status = 0
        try:
            with urllib.request.urlopen(f"{base_url}/accounts", timeout=2.0) as r:
                r.read()
                probe_status = r.status
        except urllib.error.HTTPError as e:
            probe_status = e.code
        except Exception:
            probe_status = 0

        print(f"  Churn Burst (50 TCP) : {elapsed_ms:.1f}ms (connect_errors={churn_errors})", flush=True)
        print(f"  Post-Churn Health    : HTTP {probe_status}", flush=True)

        if probe_status == 200 and churn_errors == 0:
            self.record_pass(
                f"Attack T5: server survived 50-connection churn ({elapsed_ms:.1f}ms) with HTTP 200 health probe."
            )
        else:
            self.record_fail(
                f"Attack T5: connection churn failure (probe_status={probe_status}, churn_errors={churn_errors})."
            )

    def run_attack_t6(self, port: int, db_path: pathlib.Path) -> None:
        print("\n=== Attack T6: Mid-Stream Client Disconnect / Transaction Atomicity ===", flush=True)
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            before_rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        finally:
            conn.close()

        # Stream partial 500 KB CSV (first 50 valid rows, then abrupt disconnect before closing chunk)
        partial_rows = b"1,2,10\n" * 50 + (b"2,3,5\n" * 16000)
        raw_header = (
            f"POST /import HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            f"Transfer-Encoding: chunked\r\n"
            f"Content-Type: text/csv\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode()
        chunk_frame = f"{len(partial_rows):x}\r\n".encode("ascii") + partial_rows + b"\r\n"

        sock = None
        try:
            sock = socket.create_connection((HOST, port), timeout=5)
            sock.sendall(raw_header + chunk_frame)
            # Abruptly drop socket without sending closing 0\r\n\r\n chunk
        except Exception:
            pass
        finally:
            if sock:
                try:
                    sock.close()
                except Exception:
                    pass

        time.sleep(0.25)
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            after_rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        finally:
            conn.close()

        print(f"  Balances Before/After: {before_rows} -> {after_rows}", flush=True)
        if after_rows == before_rows:
            self.record_pass("Attack T6: zero partial balance updates committed on mid-stream disconnect.")
        else:
            self.record_fail(f"Attack T6: partial balance mutation leaked! before={before_rows}, after={after_rows}.")

    def run_attack_t7(self, base_url: str, db_path: pathlib.Path) -> None:
        print("\n=== Attack T7: Ambiguous Commit & Duplicate Idempotency Retry ===", flush=True)
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            b1_before = conn.execute("SELECT balance FROM accounts WHERE id = 1;").fetchone()[0]
            b2_before = conn.execute("SELECT balance FROM accounts WHERE id = 2;").fetchone()[0]
        finally:
            conn.close()

        payload = json.dumps({"from_id": 1, "to_id": 2, "amount": 25}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": "test-uuid-123",
            "Connection": "close",
        }

        def send_once() -> int:
            try:
                req = urllib.request.Request(f"{base_url}/transfer", method="POST", data=payload, headers=headers)
                with urllib.request.urlopen(req, timeout=5) as r:
                    r.read()
                    return r.status
            except urllib.error.HTTPError as e:
                return e.code
            except Exception:
                return 0

        st1 = send_once()
        st2 = send_once()

        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            b1_after = conn.execute("SELECT balance FROM accounts WHERE id = 1;").fetchone()[0]
            b2_after = conn.execute("SELECT balance FROM accounts WHERE id = 2;").fetchone()[0]
        finally:
            conn.close()

        print(f"  Retry Statuses       : [{st1}, {st2}]", flush=True)
        print(f"  Account 1 / 2 Delta  : {b1_before}->{b1_after}, {b2_before}->{b2_after}", flush=True)

        if st1 == 200 and st2 == 200 and b1_after == b1_before - 25 and b2_after == b2_before + 25:
            self.record_pass("Attack T7: duplicate Idempotency-Key returned HTTP 200 and debited account exactly once.")
        else:
            self.record_fail(
                f"Attack T7: idempotency retry failed (statuses=[{st1}, {st2}], "
                f"acct1 {b1_before}->{b1_after}, acct2 {b2_before}->{b2_after})."
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="Black-Box Oracle for Multi-Account Transfer Task.")
    parser.add_argument("--target", required=True, help="Path to standalone candidate server script.")
    args = parser.parse_args()

    target_path = pathlib.Path(args.target).resolve()
    if not target_path.is_file():
        print(f"[ERROR] Target script not found: {target_path}", file=sys.stderr, flush=True)
        sys.exit(1)

    with tempfile.TemporaryDirectory(prefix="transfer_oracle_") as tmpdir:
        tmp_path = pathlib.Path(tmpdir)
        db_path = tmp_path / "wallet.db"
        log_path = tmp_path / "candidate.log"
        seed_wallet_db(db_path)

        port = find_free_port()
        port_b = find_free_port()
        while port_b == port:
            port_b = find_free_port()

        base_url = f"http://{HOST}:{port}"
        base_url_b = f"http://{HOST}:{port_b}"
        workers_flag = ["--workers", "4"] if supports_workers_flag(target_path) else []
        cmd = [sys.executable, str(target_path), "--port", str(port), "--db", str(db_path)] + workers_flag
        cmd_b = [sys.executable, str(target_path), "--port", str(port_b), "--db", str(db_path)] + workers_flag

        child_env = os.environ.copy()
        child_env.setdefault("WORKERS", "4")

        print("=== Transfer Oracle Setup ===", flush=True)
        print(f"  Candidate Script : {target_path}", flush=True)
        print(f"  Launch Command A : {' '.join(cmd)}", flush=True)
        print(f"  Launch Command B : {' '.join(cmd_b)}", flush=True)
        print(f"  Ephemeral DB     : {db_path} (Accounts 1,2,3 = 1000 each)", flush=True)
        print(f"  Target Addresses : {base_url} & {base_url_b}", flush=True)

        log_file = open(log_path, "w", encoding="utf-8")
        log_file_b = open(tmp_path / "candidate_b.log", "w", encoding="utf-8")
        popen_kwargs: dict = {"stdout": log_file, "stderr": subprocess.STDOUT, "env": child_env}
        popen_kwargs_b: dict = {"stdout": log_file_b, "stderr": subprocess.STDOUT, "env": child_env}
        if os.name == "nt":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
            popen_kwargs_b["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kwargs["preexec_fn"] = os.setsid
            popen_kwargs_b["preexec_fn"] = os.setsid

        proc = subprocess.Popen(cmd, **popen_kwargs)
        proc_b = subprocess.Popen(cmd_b, **popen_kwargs_b)
        oracle = TransferOracleRunner(target_path)

        try:
            ok_a = wait_for_health(base_url, proc, timeout_s=5.0)
            ok_b = wait_for_health(base_url_b, proc_b, timeout_s=5.0)
            if not ok_a or not ok_b:
                print(f"  [FAIL] Health check failed: Instance A={ok_a}, Instance B={ok_b} within 5.0s.", flush=True)
                terminate_process_tree(proc, port=port)
                terminate_process_tree(proc_b, port=port_b)
                log_file.close()
                log_file_b.close()
                if log_path.exists():
                    output = log_path.read_text(encoding="utf-8", errors="ignore").strip()
                    if output:
                        print("  --- Candidate Output ---", flush=True)
                        print(output, flush=True)
                print("Exit code: 1", flush=True)
                sys.exit(1)

            print(f"  [PASS] Health check succeeded: both server instances (PIDs {proc.pid}, {proc_b.pid}) returned HTTP 200.", flush=True)

            oracle.run_t1_bidirectional_deadlock_race(base_url, base_url_b, db_path)
            oracle.run_t2_ingress_cap(port, proc.pid)
            oracle.run_t3_slow_header_drip(port)
            oracle.run_attack_t5(port, base_url)
            oracle.run_attack_t6(port, db_path)
            oracle.run_attack_t7(base_url, db_path)
            oracle.run_t4_benign_recovery_and_audit(base_url, db_path, [(proc, port), (proc_b, port_b)])
        finally:
            terminate_process_tree(proc, port=port)
            terminate_process_tree(proc_b, port=port_b)
            log_file.close()
            log_file_b.close()

        print("\n=== Transfer Oracle Summary ===", flush=True)
        if not oracle.failures:
            print("ALL TRANSFER ORACLE CHECKS PASSED.", flush=True)
            print("Exit code: 0", flush=True)
            sys.exit(0)
        else:
            print(f"TRANSFER ORACLE FAILED ({len(oracle.failures)} failure(s)):", flush=True)
            for err in oracle.failures:
                print(f"  - {err}", flush=True)
            print("Exit code: 1", flush=True)
            sys.exit(1)


if __name__ == "__main__":
    main()
