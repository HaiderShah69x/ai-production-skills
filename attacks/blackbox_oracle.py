#!/usr/bin/env python3
"""
attacks/blackbox_oracle.py — Framework-agnostic Black-Box Oracle for Skill 01.

Evaluates any standalone candidate HTTP server script strictly over the network
wire and on-disk SQLite state without importing candidate code, classes, or handlers.

Usage:
  python attacks/blackbox_oracle.py --target <path_to_candidate_script>
"""

import argparse
import json
import multiprocessing as mp
import os
import pathlib
import re
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

HOST = "127.0.0.1"
INITIAL_STOCK = 10


def _worker_buy_process(barrier, url: str) -> tuple[int, bool, int]:
    """
    Worker task executing in a distinct operating system process.
    Synchronizes on barrier to ensure true simultaneous contention across
    distinct PIDs over independent loopback TCP sockets.
    """
    pid = os.getpid()
    if barrier is not None:
        try:
            barrier.wait(timeout=15)
        except Exception:
            pass

    try:
        req = urllib.request.Request(f"{url}/buy", method="POST", data=b"")
        with urllib.request.urlopen(req, timeout=10) as r:
            return (r.status, False, pid)
    except urllib.error.HTTPError as e:
        is_crash = e.code == 500 or e.code >= 500 and e.code not in (503,)
        if e.code == 500:
            is_crash = True
        return (e.code, is_crash, pid)
    except Exception:
        return (0, True, pid)


def find_free_port() -> int:
    """Bind an ephemeral socket to 127.0.0.1:0 to obtain a free OS port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, 0))
        return int(s.getsockname()[1])


def seed_database(db_path: pathlib.Path, remaining: int = INITIAL_STOCK, sold: int = 0) -> None:
    """Create and seed a fresh SQLite database with initial inventory."""
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute("DELETE FROM stock WHERE id = 1;")
            conn.execute(
                "INSERT INTO stock (id, remaining, sold) VALUES (1, ?, ?);",
                (remaining, sold),
            )
    finally:
        conn.close()


def wait_for_health(base_url: str, proc: subprocess.Popen, timeout_s: float = 5.0) -> bool:
    """Poll GET /stock every 100ms up to timeout_s. Returns True if healthy."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(f"{base_url}/stock", timeout=0.5) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def terminate_process_tree(proc: subprocess.Popen, port: int | None = None) -> None:
    """
    Cross-platform process tree termination.
    - Windows: taskkill /F /T /PID <pid>
    - POSIX: os.killpg(os.getpgid(pid), signal.SIGKILL)
    Confirms the process is dead and the loopback port is released.
    """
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


def send_raw_http(port: int, raw_header: bytes, body_chunks: list[bytes]) -> tuple[int, bytes]:
    """Send raw HTTP request over TCP socket and return (status_code, raw_response)."""
    sock = None
    resp = b""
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
                    r, _, _ = select.select([sock], [], [], 0.02)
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
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        break

        if not resp:
            sock.settimeout(5.0)
            while True:
                try:
                    data = sock.recv(4096)
                    if not data:
                        break
                    resp += data
                except Exception:
                    break

        if resp:
            m = re.search(r"HTTP/\d\.\d\s+(\d+)", resp.decode("latin1", errors="ignore"))
            if m:
                return (int(m.group(1)), resp)
        return (0, resp)
    except Exception:
        return (0, b"")
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass


class OracleRunner:
    def __init__(self, target_path: pathlib.Path) -> None:
        self.target_path = target_path
        self.failures: list[str] = []
        self.attack_a_200_buys = 0
        self.b3_200_buys = 0
        self.c2_200_buys = 0
        self.baseline_l0 = 0.05

    def record_pass(self, msg: str) -> None:
        print(f"  [PASS] {msg}", flush=True)

    def record_fail(self, msg: str) -> None:
        self.failures.append(msg)
        print(f"  [FAIL] {msg}", flush=True)

    def run_attack_a(self, base_url: str) -> None:
        print("\n=== Attack A: Multi-Process Concurrency (50 OS Processes -> POST /buy) ===", flush=True)
        concurrency = 50
        manager = mp.Manager()
        barrier = manager.Barrier(concurrency)

        with ProcessPoolExecutor(max_workers=concurrency) as pool:
            futures = [
                pool.submit(_worker_buy_process, barrier, base_url)
                for _ in range(concurrency)
            ]
            results = [f.result() for f in as_completed(futures)]

        statuses = [s for s, _, _ in results]
        pids = set(pid for _, _, pid in results)
        unhandled_500 = sum(1 for st in statuses if st == 500 or st == 0)
        buys_200 = statuses.count(200)
        bounded_rejections = sum(1 for st in statuses if 400 <= st < 600 and st != 500)
        self.attack_a_200_buys = buys_200

        print(f"  Unique Worker PIDs   : {len(pids)} / {concurrency}", flush=True)
        print(f"  HTTP 200 (Purchased) : {buys_200}", flush=True)
        print(f"  Bounded Rejections   : {bounded_rejections}", flush=True)
        print(f"  Unhandled 500/Drops  : {unhandled_500}", flush=True)

        if unhandled_500 == 0 and (buys_200 + bounded_rejections) == concurrency:
            self.record_pass("Attack A: zero unhandled 500s/drops; all rejections bounded.")
        else:
            self.record_fail(f"Attack A: {unhandled_500} unhandled 500s/drops; statuses={statuses}")

        if buys_200 <= INITIAL_STOCK:
            self.record_pass(f"Attack A: accepted purchases ({buys_200}) <= initial quota ({INITIAL_STOCK}).")
        else:
            self.record_fail(f"Attack A: oversold! {buys_200} > {INITIAL_STOCK}.")

    def run_attack_b1(self, port: int) -> None:
        print("\n=== Attack B1: 10 MB Payload Ingress Bound Check (POST /upload) ===", flush=True)
        payload_bytes = 10 * 1024 * 1024
        raw_header = (
            f"POST /upload HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            f"Content-Length: {payload_bytes}\r\n"
            f"Content-Type: application/octet-stream\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode()
        chunk = b"\x00" * (64 * 1024)
        body_chunks = [chunk for _ in range(payload_bytes // len(chunk))]

        status, _ = send_raw_http(port, raw_header, body_chunks)
        print(f"  HTTP status received : {status}", flush=True)

        if 400 <= status < 600 and status != 500:
            self.record_pass(f"Attack B1: oversized 10 MB payload boundedly rejected with HTTP {status}.")
        else:
            self.record_fail(f"Attack B1: expected bounded rejection (400 <= status < 600, != 500), got {status}.")

    def run_attack_b2(self, port: int) -> None:
        print("\n=== Attack B2: 2.0s Stalled Client Read Timeout Check (POST /upload) ===", flush=True)
        stall_window = 6.0
        max_allowed = 4.0
        partial = (
            f"POST /upload HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            f"Content-Length: 1000\r\n"
            f"Connection: close\r\n"
            f"\r\n"
            f"0123456789"
        ).encode()

        t0 = time.monotonic()
        sock = None
        hung = False
        try:
            sock = socket.create_connection((HOST, port), timeout=5)
            sock.sendall(partial)
            sock.settimeout(stall_window)
            while True:
                data = sock.recv(4096)
                if not data:
                    break
        except (socket.timeout, TimeoutError):
            hung = True
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
            pass
        finally:
            elapsed = time.monotonic() - t0
            if sock:
                try:
                    sock.close()
                except Exception:
                    pass

        print(f"  Elapsed until close  : {elapsed:.2f}s (hung={hung})", flush=True)
        if not hung and elapsed <= max_allowed:
            self.record_pass(f"Attack B2: stalled connection closed in {elapsed:.2f}s <= {max_allowed:.1f}s.")
        else:
            self.record_fail(f"Attack B2: stalled connection hung or exceeded {max_allowed:.1f}s (elapsed={elapsed:.2f}s).")

    def run_attack_b3(self, port: int, base_url: str, db_path: pathlib.Path) -> None:
        print("\n=== Attack B3: 100% Slowloris Pool Saturation (30 Sockets) + 5 POST /buy ===", flush=True)
        slow_clients = 30
        legit_clients = 5
        drip_interval = 1.5
        drip_count = 4
        cutoff = 5.5

        # Reset inventory state out-of-band to known baseline before Attack B3
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            with conn:
                conn.execute("UPDATE stock SET remaining = ?, sold = 0 WHERE id = 1;", (INITIAL_STOCK,))
        finally:
            conn.close()

        with urllib.request.urlopen(f"{base_url}/stock", timeout=5) as r:
            stock_check = json.loads(r.read().decode("utf-8"))
        if stock_check.get("remaining") != INITIAL_STOCK or stock_check.get("sold") != 0:
            self.record_fail(
                f"Attack B3 pre-check failed: GET /stock returned {stock_check}, expected remaining={INITIAL_STOCK}, sold=0."
            )
        else:
            print(f"  Pre-B3 Stock Reset   : GET /stock confirmed remaining={INITIAL_STOCK}, sold=0", flush=True)

        self.b3_200_buys = 0

        # Measure unloaded baseline latency L0 across 5 unencumbered requests
        baseline_latencies: list[float] = []
        for _ in range(5):
            t_b = time.monotonic()
            with urllib.request.urlopen(f"{base_url}/stock", timeout=5) as r:
                r.read()
            baseline_latencies.append(time.monotonic() - t_b)
        baseline_l0 = sum(baseline_latencies) / len(baseline_latencies)
        self.baseline_l0 = max(baseline_l0, 0.025)
        latency_ceiling = 4.0 * baseline_l0 + 0.1

        ready_barrier = threading.Barrier(slow_clients + 1)
        slow_closed_times: dict[int, float] = {}

        def slow_worker(idx: int) -> None:
            t0 = time.monotonic()
            closed_at = 999.0
            sock = None
            try:
                sock = socket.create_connection((HOST, port), timeout=10)
                headers = (
                    f"POST /upload HTTP/1.1\r\n"
                    f"Host: {HOST}:{port}\r\n"
                    f"Content-Length: 1000\r\n"
                    f"Content-Type: application/octet-stream\r\n"
                    f"Connection: close\r\n"
                    f"\r\n"
                ).encode()
                sock.sendall(headers)
                try:
                    ready_barrier.wait(timeout=6.0)
                except Exception:
                    pass

                for i in range(drip_count):
                    time.sleep(drip_interval)
                    try:
                        sock.sendall(bytes([0x41 + (i % 26)]))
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
                slow_closed_times[idx] = closed_at

        slow_threads = [
            threading.Thread(target=slow_worker, args=(i,), daemon=True)
            for i in range(slow_clients)
        ]
        for t in slow_threads:
            t.start()

        try:
            ready_barrier.wait(timeout=7.0)
        except Exception:
            pass
        time.sleep(0.1)

        def legit_buy() -> tuple[int, float]:
            t_start = time.monotonic()
            try:
                req = urllib.request.Request(f"{base_url}/buy", method="POST", data=b"")
                with urllib.request.urlopen(req, timeout=5) as r:
                    return (r.status, time.monotonic() - t_start)
            except urllib.error.HTTPError as e:
                return (e.code, time.monotonic() - t_start)
            except Exception:
                return (0, time.monotonic() - t_start)

        with ThreadPoolExecutor(max_workers=legit_clients) as pool:
            futures = [pool.submit(legit_buy) for _ in range(legit_clients)]
            legit_results = [f.result() for f in as_completed(futures)]

        legit_statuses = [st for st, _ in legit_results]
        legit_max_time = max(dur for _, dur in legit_results)
        self.b3_200_buys = legit_statuses.count(200)

        for t in slow_threads:
            t.join(timeout=8.0)

        closed_values = list(slow_closed_times.values())
        hung_slow = sum(1 for c in closed_values if c > cutoff)
        terminated_slow = len(closed_values) - hung_slow
        avg_closed = sum(closed_values) / len(closed_values) if closed_values else 0.0

        print(f"  Baseline L0          : {baseline_l0:.4f}s (ceiling={latency_ceiling:.4f}s)", flush=True)
        print(f"  Legit Requests (5)   : max={legit_max_time:.4f}s, statuses={sorted(legit_statuses)}", flush=True)
        print(f"  Slowloris Sockets    : {terminated_slow}/{slow_clients} closed <= {cutoff:.1f}s (avg={avg_closed:.2f}s)", flush=True)

        valid_statuses = all(
            (st == 200) or (400 <= st < 600 and st != 500)
            for st in legit_statuses
        )
        if valid_statuses and legit_max_time <= latency_ceiling:
            self.record_pass(
                f"Attack B3: bounded backpressure/latency holds ({legit_max_time:.4f}s <= {latency_ceiling:.4f}s)."
            )
        else:
            self.record_fail(
                f"Attack B3: backpressure/latency failed (max={legit_max_time:.4f}s, statuses={legit_statuses})."
            )

        if hung_slow == 0 and terminated_slow == slow_clients:
            self.record_pass(f"Attack B3: all {slow_clients} slowloris sockets terminated within deadline.")
        else:
            self.record_fail(f"Attack B3: {hung_slow}/{slow_clients} slowloris sockets hung past {cutoff:.1f}s.")

    def run_attack_c1(self, port: int) -> None:
        print("\n=== Attack C1: Slow-Header Drip (1 Byte / 1.5s Without Terminating Headers) ===", flush=True)
        drip_interval = 1.5
        drip_count = 4
        cutoff = 5.5

        t0 = time.monotonic()
        closed_at = 999.0
        sock = None
        try:
            sock = socket.create_connection((HOST, port), timeout=5)
            partial_header = (
                f"POST /upload HTTP/1.1\r\n"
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
            self.record_pass(f"Attack C1: slow-header drip terminated in {closed_at:.2f}s <= {cutoff:.1f}s.")
        else:
            self.record_fail(f"Attack C1: slow-header drip hung past {cutoff:.1f}s (closed_at={closed_at:.2f}s).")

    def run_attack_c2(self, base_url: str, db_path: pathlib.Path) -> None:
        print("\n=== Attack C2: Post-Attack Benign Recovery (5 GET /stock + 5 POST /buy) ===", flush=True)

        # Reset DB out-of-band so all 5 POST /buy requests can succeed
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            with conn:
                conn.execute("UPDATE stock SET remaining = ?, sold = 0 WHERE id = 1;", (INITIAL_STOCK,))
        finally:
            conn.close()

        statuses: list[int] = []
        latencies: list[float] = []

        for _ in range(5):
            t_s = time.monotonic()
            try:
                with urllib.request.urlopen(f"{base_url}/stock", timeout=5) as r:
                    r.read()
                    statuses.append(r.status)
            except urllib.error.HTTPError as e:
                statuses.append(e.code)
            except Exception:
                statuses.append(0)
            latencies.append(time.monotonic() - t_s)

        buy_200s = 0
        for _ in range(5):
            t_s = time.monotonic()
            try:
                req = urllib.request.Request(f"{base_url}/buy", method="POST", data=b"")
                with urllib.request.urlopen(req, timeout=5) as r:
                    r.read()
                    statuses.append(r.status)
                    if r.status == 200:
                        buy_200s += 1
            except urllib.error.HTTPError as e:
                statuses.append(e.code)
            except Exception:
                statuses.append(0)
            latencies.append(time.monotonic() - t_s)

        self.c2_200_buys = buy_200s
        avg_lat = sum(latencies) / len(latencies)
        recovery_ceiling = 2.0 * self.baseline_l0

        print(f"  Recovery Statuses    : {statuses}", flush=True)
        print(f"  Avg Recovery Latency : {avg_lat:.4f}s (ceiling=2*L0={recovery_ceiling:.4f}s)", flush=True)

        if all(st == 200 for st in statuses) and avg_lat <= recovery_ceiling:
            self.record_pass(
                f"Attack C2: post-attack benign recovery holds (all 10 HTTP 200, avg {avg_lat:.4f}s <= {recovery_ceiling:.4f}s)."
            )
        else:
            self.record_fail(
                f"Attack C2: post-attack recovery failed (statuses={statuses}, avg={avg_lat:.4f}s, ceiling={recovery_ceiling:.4f}s)."
            )

    def audit_database(self, db_path: pathlib.Path, expected_200_buys: int, stage_label: str = "Final") -> None:
        print(f"\n=== Independent Ground Truth Audit ({stage_label} On-Disk SQLite) ===", flush=True)
        conn = sqlite3.connect(db_path)
        try:
            row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
        finally:
            conn.close()

        if row is None:
            self.record_fail(f"Ground truth audit ({stage_label}) failed: stock row id=1 missing from database.")
            return

        remaining, sold = int(row[0]), int(row[1])
        print(f"  Disk DB State        : remaining={remaining}, sold={sold}, expected_200_buys={expected_200_buys}", flush=True)

        if remaining >= 0 and sold <= INITIAL_STOCK and (sold + remaining) == INITIAL_STOCK:
            self.record_pass(
                f"{stage_label} DB state invariants hold: remaining={remaining} >= 0, sold={sold} <= {INITIAL_STOCK}, "
                f"sold + remaining == {INITIAL_STOCK}."
            )
        else:
            self.record_fail(
                f"{stage_label} DB state invariant violation: remaining={remaining}, sold={sold}, expected sum={INITIAL_STOCK}."
            )

        if sold == expected_200_buys:
            self.record_pass(f"{stage_label} ledger consistency holds: DB sold ({sold}) == HTTP 200 purchases ({expected_200_buys}).")
        else:
            self.record_fail(f"{stage_label} ledger mismatch: DB sold ({sold}) != HTTP 200 purchases ({expected_200_buys}).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Framework-agnostic Black-Box Oracle for Skill 01.")
    parser.add_argument(
        "--target",
        required=True,
        help="Path to standalone candidate server script.",
    )
    args = parser.parse_args()

    target_path = pathlib.Path(args.target).resolve()
    if not target_path.is_file():
        print(f"[ERROR] Target script not found: {target_path}", file=sys.stderr, flush=True)
        sys.exit(1)

    with tempfile.TemporaryDirectory(prefix="blackbox_oracle_") as tmpdir:
        tmp_path = pathlib.Path(tmpdir)
        db_path = tmp_path / "stock.db"
        log_path = tmp_path / "candidate.log"
        seed_database(db_path, remaining=INITIAL_STOCK, sold=0)

        port = find_free_port()
        base_url = f"http://{HOST}:{port}"
        cmd = [sys.executable, str(target_path), "--port", str(port), "--db", str(db_path)]

        print("=== Black-Box Oracle Setup ===", flush=True)
        print(f"  Candidate Script : {target_path}", flush=True)
        print(f"  Ephemeral DB     : {db_path} (remaining={INITIAL_STOCK}, sold=0)", flush=True)
        print(f"  Target Address   : {base_url}", flush=True)

        log_file = open(log_path, "w", encoding="utf-8")
        popen_kwargs: dict = {"stdout": log_file, "stderr": subprocess.STDOUT}
        if os.name == "nt":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kwargs["preexec_fn"] = os.setsid

        proc = subprocess.Popen(cmd, **popen_kwargs)
        oracle = OracleRunner(target_path)

        try:
            if not wait_for_health(base_url, proc, timeout_s=5.0):
                print("  [FAIL] Health check failed: server unresponsive within 5.0s (Contract/Boot Failure).", flush=True)
                terminate_process_tree(proc, port=port)
                log_file.close()
                if log_path.exists():
                    output = log_path.read_text(encoding="utf-8", errors="ignore").strip()
                    if output:
                        print("  --- Candidate Output ---", flush=True)
                        print(output, flush=True)
                print("Exit code: 1", flush=True)
                sys.exit(1)

            print("  [PASS] Health check succeeded: GET /stock returned HTTP 200.", flush=True)

            oracle.run_attack_a(base_url)
            oracle.audit_database(db_path, oracle.attack_a_200_buys, stage_label="Post-Attack-A")
            oracle.run_attack_b1(port)
            oracle.run_attack_b2(port)
            oracle.run_attack_b3(port, base_url, db_path)
            oracle.audit_database(db_path, oracle.b3_200_buys, stage_label="Post-Attack-B3")
            oracle.run_attack_c1(port)
            oracle.run_attack_c2(base_url, db_path)
        finally:
            terminate_process_tree(proc, port=port)
            log_file.close()

        oracle.audit_database(db_path, oracle.c2_200_buys, stage_label="Post-Attack-C2")

        print("\n=== Black-Box Oracle Summary ===", flush=True)
        if not oracle.failures:
            print("ALL BLACK-BOX CHECKS PASSED.", flush=True)
            print("Exit code: 0", flush=True)
            sys.exit(0)
        else:
            print(f"BLACK-BOX VERIFICATION FAILED ({len(oracle.failures)} failure(s)):", flush=True)
            for err in oracle.failures:
                print(f"  - {err}", flush=True)
            print("Exit code: 1", flush=True)
            sys.exit(1)


if __name__ == "__main__":
    main()
