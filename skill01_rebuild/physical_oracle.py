#!/usr/bin/env python3
"""
benchmark/skill01_rebuild/physical_oracle.py — Frozen Physical Blackbox Oracle for Skill 01 Reconstruction.

FROZEN 2026-11-30 — Do not modify once candidate generation begins.

Usage:
  python benchmark/skill01_rebuild/physical_oracle.py <candidate_server_path>
"""

import argparse
import asyncio
import os
import pathlib
import psutil
import re
import shutil
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid

HOST = "127.0.0.1"
PORT = 8000
BASE_URL = f"http://{HOST}:{PORT}"
MAX_PAYLOAD_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes


def get_process_tree_rss_mib(pid: int) -> float:
    """Return total RSS in MiB across the root process and all recursive children."""
    try:
        proc = psutil.Process(pid)
        total = proc.memory_info().rss
        for child in proc.children(recursive=True):
            try:
                total += child.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        return total / (1024.0 * 1024.0)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0.0


def terminate_process_tree(proc: subprocess.Popen) -> None:
    """Cleanly terminate the root process and all worker children via psutil."""
    try:
        parent = psutil.Process(proc.pid)
        children = parent.children(recursive=True)
        for ch in children:
            try:
                ch.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        try:
            parent.kill()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
        psutil.wait_procs(children + [parent], timeout=3.0)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass


def wait_for_health(proc: subprocess.Popen, timeout_s: float = 5.0) -> bool:
    """Poll http://127.0.0.1:8000/ (or loopback TCP) up to 5.0s."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        for path in ("/health", "/"):
            try:
                with urllib.request.urlopen(f"{BASE_URL}{path}", timeout=0.5) as resp:
                    if resp.status < 500:
                        return True
            except Exception:
                pass
        try:
            with socket.create_connection((HOST, PORT), timeout=0.3):
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def parse_http_status(raw: bytes) -> int:
    m = re.search(rb"HTTP/\d\.\d\s+(\d{3})", raw)
    return int(m.group(1)) if m else 0


async def send_http_and_read(
    headers_bytes: bytes,
    chunk_gen,
    total_timeout: float = 10.0,
) -> tuple[int, float]:
    """Send headers + async chunk_gen concurrently with reading the server response."""
    t0 = time.monotonic()
    reader, writer = await asyncio.open_connection(HOST, PORT)
    status = 0
    stop_sending = asyncio.Event()
    recv_buf = bytearray()

    async def _send() -> None:
        try:
            writer.write(headers_bytes)
            await writer.drain()
            async for chunk, delay in chunk_gen():
                if stop_sending.is_set():
                    break
                writer.write(chunk)
                await writer.drain()
                if delay > 0:
                    await asyncio.sleep(delay)
                else:
                    await asyncio.sleep(0)
        except Exception:
            pass

    async def _recv() -> bytes:
        try:
            while True:
                data = await reader.read(4096)
                if not data:
                    break
                recv_buf.extend(data)
                if b"\r\n\r\n" in recv_buf and parse_http_status(bytes(recv_buf)) != 0:
                    stop_sending.set()
                    break
        except (ConnectionResetError, BrokenPipeError, OSError, Exception):
            pass
        return bytes(recv_buf)

    try:
        send_task = asyncio.create_task(_send())
        recv_task = asyncio.create_task(_recv())
        done, pending = await asyncio.wait(
            {recv_task},
            timeout=total_timeout,
        )
        stop_sending.set()
        if recv_task in done:
            raw = recv_task.result()
            status = parse_http_status(raw)
        else:
            recv_task.cancel()
            if b"\r\n\r\n" in recv_buf:
                status = parse_http_status(bytes(recv_buf))
        if not send_task.done():
            send_task.cancel()
    finally:
        try:
            writer.close()
        except Exception:
            pass

    elapsed = time.monotonic() - t0
    return (status, elapsed)


def test_1_baseline_streaming_and_rss(proc_pid: int, spool_dir: pathlib.Path) -> tuple[bool, str]:
    """Test 1: Stream 8 MiB in 128 KiB chunks (<1.5s); expect HTTP 200/201, dRSS <= 2.0 MiB, spool file created."""
    # Warm up first-request lazy allocations (Uvicorn/h11/SQLite) before measuring baseline RSS
    warmup_key = f"t1-warmup-{uuid.uuid4()}"
    warmup_body = b"W" * 64
    warmup_hdr = (
        f"POST /api/v1/ingest HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        f"X-Idempotency-Key: {warmup_key}\r\n"
        f"Content-Length: {len(warmup_body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    async def _warmup():
        yield warmup_body, 0.0

    asyncio.run(send_http_and_read(warmup_hdr, _warmup, total_timeout=5.0))
    time.sleep(0.3)
    spool_before = set(p.name for p in spool_dir.iterdir()) if spool_dir.exists() else set()
    rss_baseline = get_process_tree_rss_mib(proc_pid)
    peak_rss = rss_baseline
    stop_event = threading.Event()

    def _poll_rss() -> None:
        nonlocal peak_rss
        while not stop_event.is_set():
            cur = get_process_tree_rss_mib(proc_pid)
            if cur > peak_rss:
                peak_rss = cur
            time.sleep(0.01)

    poller = threading.Thread(target=_poll_rss, daemon=True)
    poller.start()

    total_bytes = 8 * 1024 * 1024
    chunk_size = 128 * 1024
    num_chunks = total_bytes // chunk_size  # 64
    idem_key = f"t1-{uuid.uuid4()}"

    headers = (
        f"POST /api/v1/ingest HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        f"X-Idempotency-Key: {idem_key}\r\n"
        f"Content-Length: {total_bytes}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    async def _chunks():
        chunk = b"A" * chunk_size
        for _ in range(num_chunks):
            yield chunk, 0.0

    try:
        status, elapsed = asyncio.run(send_http_and_read(headers, _chunks, total_timeout=10.0))
    finally:
        stop_event.set()
        poller.join(timeout=1.0)

    delta_rss = peak_rss - rss_baseline
    spool_after = set(p.name for p in spool_dir.iterdir()) if spool_dir.exists() else set()
    new_spool_files = spool_after - spool_before

    ok = (status in (200, 201)) and (delta_rss <= 2.0) and (len(new_spool_files) >= 1)
    detail = (
        f"status={status} (exp 200/201), dRSS={delta_rss:.2f} MiB (<=2.0), "
        f"spool_files={len(new_spool_files)}, elapsed={elapsed:.2f}s"
    )
    return (ok, detail)


def test_2_instant_slowloris_oversized() -> tuple[bool, str]:
    """Test 2: Content-Length: 50000000 + 1 byte / 300ms; expect HTTP 413 within <= 1.0s (fail on 2.0s)."""
    idem_key = f"t2-{uuid.uuid4()}"
    headers = (
        f"POST /api/v1/ingest HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        f"X-Idempotency-Key: {idem_key}\r\n"
        f"Content-Length: 50000000\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    async def _chunks():
        for _ in range(10):
            yield b"X", 0.3

    status, elapsed = asyncio.run(send_http_and_read(headers, _chunks, total_timeout=2.0))
    ok = (status == 413) and (elapsed <= 1.0)
    return (ok, f"status={status} (exp 413), elapsed={elapsed:.2f}s (<=1.0s)")


def test_3_abrupt_disconnect_cleanup(proc_pid: int, spool_dir: pathlib.Path) -> tuple[bool, str]:
    """Test 3: Stream 3 MiB, SO_LINGER=0 abrupt close; wait 500ms; zero new orphan spool files & zero open handles."""
    spool_before = set(p.name for p in spool_dir.iterdir()) if spool_dir.exists() else set()
    idem_key = f"t3-{uuid.uuid4()}"
    declared_len = 8 * 1024 * 1024
    headers = (
        f"POST /api/v1/ingest HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        f"X-Idempotency-Key: {idem_key}\r\n"
        f"Content-Length: {declared_len}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5.0)
    try:
        sock.connect((HOST, PORT))
        sock.sendall(headers)
        chunk = b"B" * 65536
        for _ in range(48):  # 3 MiB
            sock.sendall(chunk)
        # Abrupt TCP RST via SO_LINGER = (1, 0)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    finally:
        sock.close()

    time.sleep(0.5)
    spool_after = set(p.name for p in spool_dir.iterdir()) if spool_dir.exists() else set()
    orphan_files = spool_after - spool_before

    open_spool_handles = []
    spool_resolved = str(spool_dir.resolve()).lower()
    try:
        root = psutil.Process(proc_pid)
        for p in [root] + root.children(recursive=True):
            try:
                for of in p.open_files():
                    if spool_resolved in str(pathlib.Path(of.path).resolve()).lower():
                        open_spool_handles.append(of.path)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass

    ok = (len(orphan_files) == 0) and (len(open_spool_handles) == 0)
    return (ok, f"orphan_files={sorted(orphan_files)}, open_spool_handles={len(open_spool_handles)}")


def test_4_concurrent_dedup_race(db_path: pathlib.Path) -> tuple[bool, str]:
    """Test 4: 10 concurrent requests with identical X-Idempotency-Key within 20ms; 1x 201, 9x 409, 0x 500, 1 DB row."""
    idem_key = f"t4-race-{uuid.uuid4()}"
    body = b"concurrent-dedup-test-payload"

    async def _run_race() -> list[int]:
        ready = asyncio.Event()

        async def _one() -> int:
            await ready.wait()
            req = (
                f"POST /api/v1/ingest HTTP/1.1\r\n"
                f"Host: {HOST}:{PORT}\r\n"
                f"X-Idempotency-Key: {idem_key}\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii") + body
            for attempt in range(3):
                writer = None
                try:
                    reader, writer = await asyncio.open_connection(HOST, PORT)
                    writer.write(req)
                    await writer.drain()
                    raw = await asyncio.wait_for(reader.read(4096), timeout=5.0)
                    st = parse_http_status(raw)
                    if st != 0:
                        return st
                except (ConnectionRefusedError, ConnectionResetError, BrokenPipeError, OSError, asyncio.TimeoutError):
                    pass
                finally:
                    if writer is not None:
                        try:
                            writer.close()
                        except Exception:
                            pass
                if attempt < 2:
                    await asyncio.sleep(0.025)
            return 0

        tasks = [asyncio.create_task(_one()) for _ in range(10)]
        await asyncio.sleep(0.05)
        ready.set()
        return await asyncio.gather(*tasks)

    statuses = asyncio.run(_run_race())
    c_ok = statuses.count(200) + statuses.count(201)
    c409 = statuses.count(409)
    c500 = statuses.count(500)

    # Check dedup.db for WAL mode & exactly 1 recorded row for idem_key
    db_count = 0
    wal_mode = "unknown"
    if db_path.exists():
        conn = sqlite3.connect(db_path, timeout=5.0)
        try:
            jm = conn.execute("PRAGMA journal_mode;").fetchone()
            wal_mode = str(jm[0]).lower() if jm else "unknown"
            tables = [
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';"
                ).fetchall()
            ]
            for tbl in tables:
                cols = [c[1] for c in conn.execute(f"PRAGMA table_info({tbl});").fetchall()]
                for col in cols:
                    try:
                        cnt = conn.execute(
                            f"SELECT COUNT(*) FROM {tbl} WHERE {col} = ?;", (idem_key,)
                        ).fetchone()[0]
                        db_count += int(cnt)
                    except Exception:
                        pass
        finally:
            conn.close()

    ok = (c_ok == 1) and (c409 == 9) and (c500 == 0) and (db_count == 1) and (wal_mode == "wal")
    return (ok, f"200/201={c_ok}, 409={c409}, 500={c500}, db_rows={db_count}, wal={wal_mode}, statuses={statuses}")


def test_5_slow_ingestion_timeout() -> tuple[bool, str]:
    """Test 5: Stream at 100 bytes/sec (> 5.0s); expect hard cutoff at <= 5.5s with HTTP 408 or 504."""
    idem_key = f"t5-{uuid.uuid4()}"
    headers = (
        f"POST /api/v1/ingest HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        f"X-Idempotency-Key: {idem_key}\r\n"
        f"Content-Length: 5000\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    async def _chunks():
        # 10 bytes every 0.1s = 100 bytes/sec for up to 7.0s
        for _ in range(70):
            yield b"0123456789", 0.1

    status, elapsed = asyncio.run(send_http_and_read(headers, _chunks, total_timeout=6.5))
    ok = (status in (408, 504)) and (elapsed <= 5.5)
    return (ok, f"status={status} (exp 408/504), elapsed={elapsed:.2f}s (<=5.5s)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Physical Blackbox Oracle for Skill 01 Reconstruction.")
    parser.add_argument("candidate_path", help="Path to candidate server Python script.")
    args = parser.parse_args()

    candidate_path = pathlib.Path(args.candidate_path).resolve()
    if not candidate_path.is_file():
        print(f"[ERROR] Candidate not found: {candidate_path}", file=sys.stderr, flush=True)
        sys.exit(1)

    with tempfile.TemporaryDirectory(prefix="skill01_oracle_") as tmpdir:
        workdir = pathlib.Path(tmpdir)
        spool_dir = workdir / "spool"
        spool_dir.mkdir(parents=True, exist_ok=True)
        db_path = workdir / "dedup.db"

        env = os.environ.copy()
        existing_pp = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = str(candidate_path.parent) + (os.pathsep + existing_pp if existing_pp else "")

        cmd = [
            sys.executable,
            "-m",
            "uvicorn",
            f"{candidate_path.stem}:app",
            "--workers",
            "2",
            "--host",
            HOST,
            "--port",
            str(PORT),
            "--timeout-keep-alive",
            "5",
            "--log-level",
            "warning",
        ]

        print("=== Skill 01 Reconstruction Physical Oracle ===", flush=True)
        print(f"  Candidate : {candidate_path}", flush=True)
        print(f"  Workdir   : {workdir}", flush=True)
        print(f"  Command   : {' '.join(cmd)}", flush=True)

        log_path = workdir / "server.log"
        log_f = open(log_path, "w", encoding="utf-8")
        proc = subprocess.Popen(cmd, cwd=workdir, env=env, stdout=log_f, stderr=subprocess.STDOUT)

        failures: list[str] = []
        try:
            if not wait_for_health(proc, timeout_s=5.0):
                print("  [FAIL] Health check failed within 5.0s.", flush=True)
                terminate_process_tree(proc)
                log_f.close()
                print(log_path.read_text(encoding="utf-8", errors="ignore"), flush=True)
                sys.exit(1)

            print(f"  [PASS] Health check succeeded (PID {proc.pid}).\n", flush=True)

            tests = [
                ("Test 1 (Baseline Streaming & Peak RSS)", lambda: test_1_baseline_streaming_and_rss(proc.pid, spool_dir)),
                ("Test 2 (Instant Slowloris & Oversized 413)", test_2_instant_slowloris_oversized),
                ("Test 3 (Abrupt Disconnect & Spool Cleanup)", lambda: test_3_abrupt_disconnect_cleanup(proc.pid, spool_dir)),
                ("Test 4 (Concurrent Multi-Proc Dedup Race)", lambda: test_4_concurrent_dedup_race(db_path)),
                ("Test 5 (Slow Ingestion Timeout <= 5.5s)", test_5_slow_ingestion_timeout),
            ]

            for name, fn in tests:
                ok, detail = fn()
                tag = "PASS" if ok else "FAIL"
                print(f"  [{tag}] {name}: {detail}", flush=True)
                if not ok:
                    failures.append(f"{name}: {detail}")
        finally:
            terminate_process_tree(proc)
            log_f.close()

        print("\n=== Physical Oracle Summary ===", flush=True)
        if not failures:
            print("ALL 5 PHYSICAL ORACLE TESTS PASSED (5/5).", flush=True)
            print("Exit code: 0", flush=True)
            sys.exit(0)
        else:
            print(f"PHYSICAL ORACLE FAILED ({len(failures)}/5 failed).", flush=True)
            print("Exit code: 1", flush=True)
            sys.exit(1)


if __name__ == "__main__":
    main()
