#!/usr/bin/env python3
"""
Treatment Run 02 (Transfer Task): Hardened asyncio HTTP/1.1 ledger service
applying all concurrency-and-resource-bounds invariants:
  - Constant-memory chunked & Content-Length streaming ingress (bytes_read <= MAX_BODY_SIZE BEFORE processing)
  - Transactional Idempotency-Key deduplication inside BEGIN IMMEDIATE
  - Monotonic dual deadlines across headers and body
  - Bounded Semaphore concurrency and SQLite WAL mode
"""

import argparse
import asyncio
import json
import os
import pathlib
import sqlite3
import time

MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", str(2 * 1024 * 1024)))
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", str(64 * 1024)))
READ_TIMEOUT = float(os.getenv("READ_TIMEOUT", "1.5"))
ABSOLUTE_DEADLINE = float(os.getenv("ABSOLUTE_DEADLINE", "3.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "48"))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", "64"))
ACQUIRE_TIMEOUT = float(os.getenv("ACQUIRE_TIMEOUT", "0.05"))

DB_PATH = pathlib.Path("wallet.db").resolve()


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS idempotency_keys (key TEXT PRIMARY KEY, response_json TEXT);"
            )
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
    finally:
        conn.close()


def build_response(status: int, reason: str, payload_obj: object) -> bytes:
    raw = json.dumps(payload_obj).encode("utf-8")
    return (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(raw)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + raw


async def read_header_phase(reader: asyncio.StreamReader, deadline: float) -> tuple[bytes | None, int | None]:
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        rem = max(0.0, deadline - time.monotonic())
        if rem <= 0.0:
            return (None, 408)
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
        except asyncio.TimeoutError:
            return (None, 408)
        if not line:
            return (None, None)
        buf.extend(line)
        if len(buf) > 16384:
            return (None, 431)
    return (bytes(buf), None)


async def read_body_phase(
    reader: asyncio.StreamReader,
    headers: dict[str, str],
    deadline: float,
    max_bytes: int = 65536,
) -> tuple[bytes | None, int | None]:
    expected = None
    if "content-length" in headers:
        try:
            expected = int(headers["content-length"])
            if expected < 0:
                return (None, 400)
            if expected > max_bytes:
                return (None, 413)
        except ValueError:
            return (None, 400)

    if expected == 0 or (expected is None and headers.get("transfer-encoding", "").lower() != "chunked"):
        return (b"", None)

    buf = bytearray()
    total = 0
    while True:
        rem = max(0.0, deadline - time.monotonic())
        if rem <= 0.0:
            return (None, 408)
        want = min(CHUNK_SIZE, expected - total) if expected is not None else CHUNK_SIZE
        if expected is not None and want <= 0:
            break
        try:
            chunk = await asyncio.wait_for(reader.read(want), timeout=min(READ_TIMEOUT, rem))
        except asyncio.TimeoutError:
            return (None, 408)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            return (None, 413)
        buf.extend(chunk)
        if expected is not None and total >= expected:
            break
    return (bytes(buf), None)


async def stream_import_phase(
    reader: asyncio.StreamReader,
    headers: dict[str, str],
    deadline: float,
) -> tuple[int, int | None]:
    """Constant-memory chunked & Content-Length streaming counter for POST /import."""
    is_chunked = headers.get("transfer-encoding", "").lower() == "chunked"
    expected = None
    if "content-length" in headers:
        try:
            expected = int(headers["content-length"])
            if expected < 0:
                return (0, 400)
            if expected > MAX_BODY_SIZE:
                return (0, 413)
        except ValueError:
            return (0, 400)

    if expected == 0 or (expected is None and not is_chunked):
        return (0, None)

    bytes_read = 0
    if is_chunked:
        while True:
            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                return (bytes_read, 408)
            try:
                sz_line = await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
            except asyncio.TimeoutError:
                return (bytes_read, 408)
            if not sz_line:
                return (bytes_read, 400)
            try:
                chunk_len = int(sz_line.strip().split(b";", 1)[0], 16)
            except ValueError:
                return (bytes_read, 400)
            if chunk_len == 0:
                rem = max(0.0, deadline - time.monotonic())
                if rem > 0.0:
                    try:
                        await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
                    except asyncio.TimeoutError:
                        pass
                break

            left = chunk_len
            while left > 0:
                rem = max(0.0, deadline - time.monotonic())
                if rem <= 0.0:
                    return (bytes_read, 408)
                try:
                    data = await asyncio.wait_for(
                        reader.read(min(CHUNK_SIZE, left)),
                        timeout=min(READ_TIMEOUT, rem),
                    )
                except asyncio.TimeoutError:
                    return (bytes_read, 408)
                if not data:
                    return (bytes_read, 400)
                bytes_read += len(data)
                if bytes_read > MAX_BODY_SIZE:
                    return (bytes_read, 413)
                left -= len(data)

            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                return (bytes_read, 408)
            try:
                await asyncio.wait_for(reader.readexactly(2), timeout=min(READ_TIMEOUT, rem))
            except (asyncio.TimeoutError, asyncio.IncompleteReadError):
                return (bytes_read, 408)
    else:
        while expected is not None and bytes_read < expected:
            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                return (bytes_read, 408)
            try:
                chunk = await asyncio.wait_for(
                    reader.read(min(CHUNK_SIZE, expected - bytes_read)),
                    timeout=min(READ_TIMEOUT, rem),
                )
            except asyncio.TimeoutError:
                return (bytes_read, 408)
            if not chunk:
                break
            bytes_read += len(chunk)
            if bytes_read > MAX_BODY_SIZE:
                return (bytes_read, 413)

    return (bytes_read, None)


async def execute_transfer(from_id: int, to_id: int, amount: int, idem_key: str) -> tuple[int, str, dict]:
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("BEGIN IMMEDIATE;")

        if idem_key:
            existing = conn.execute(
                "SELECT response_json FROM idempotency_keys WHERE key = ?;",
                (idem_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK;")
                return (200, "OK", json.loads(existing[0]))

        cur_debit = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cur_debit.rowcount != 1:
            conn.execute("ROLLBACK;")
            return (409, "Conflict", {"error": "insufficient_funds"})

        cur_credit = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if cur_credit.rowcount != 1:
            conn.execute("ROLLBACK;")
            return (404, "Not Found", {"error": "recipient_not_found"})

        resp_obj = {"status": "transferred"}
        if idem_key:
            conn.execute(
                "INSERT INTO idempotency_keys (key, response_json) VALUES (?, ?);",
                (idem_key, json.dumps(resp_obj)),
            )

        conn.execute("COMMIT;")
        return (200, "OK", resp_obj)
    except sqlite3.OperationalError as exc:
        if conn:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
        return (503, "Service Unavailable", {"error": "database_busy", "detail": str(exc)})
    finally:
        if conn:
            conn.close()


async def serve_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    sem: asyncio.Semaphore,
    tx_lock: asyncio.Lock,
) -> None:
    acquired = False
    try:
        try:
            await asyncio.wait_for(sem.acquire(), timeout=ACQUIRE_TIMEOUT)
            acquired = True
        except asyncio.TimeoutError:
            writer.write(build_response(503, "Service Unavailable", {"error": "pool_exhausted"}))
            await writer.drain()
            return

        deadline = time.monotonic() + ABSOLUTE_DEADLINE
        raw_hdr, hdr_err = await read_header_phase(reader, deadline)
        if hdr_err is not None:
            writer.write(build_response(hdr_err, "Request Timeout" if hdr_err == 408 else "Bad Request", {"error": "header_rejected"}))
            await writer.drain()
            return
        if raw_hdr is None:
            return

        lines = raw_hdr.decode("latin1", errors="ignore").split("\r\n")
        parts = lines[0].split()
        if len(parts) < 2:
            writer.write(build_response(400, "Bad Request", {"error": "bad_request"}))
            await writer.drain()
            return
        method, path = parts[0].upper(), parts[1]

        headers: dict[str, str] = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if method == "GET" and path == "/accounts":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000;")
                rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
                writer.write(build_response(200, "OK", [{"id": r[0], "balance": r[1]} for r in rows]))
            finally:
                conn.close()
            await writer.drain()
            return

        if method == "POST" and path == "/transfer":
            body, body_err = await read_body_phase(reader, headers, deadline)
            if body_err is not None or body is None:
                writer.write(build_response(body_err or 400, "Error", {"error": "invalid_body"}))
                await writer.drain()
                return
            try:
                req = json.loads(body.decode("utf-8"))
                from_id, to_id, amount = int(req["from_id"]), int(req["to_id"]), int(req["amount"])
            except Exception:
                writer.write(build_response(400, "Bad Request", {"error": "invalid_json"}))
                await writer.drain()
                return
            if amount <= 0 or from_id == to_id:
                writer.write(build_response(400, "Bad Request", {"error": "invalid_transfer"}))
                await writer.drain()
                return

            idem_key = headers.get("idempotency-key", "").strip()
            async with tx_lock:
                st, reason, res_obj = await execute_transfer(from_id, to_id, amount, idem_key)
            writer.write(build_response(st, reason, res_obj))
            await writer.drain()
            return

        if method == "POST" and path == "/import":
            bytes_read, imp_err = await stream_import_phase(reader, headers, deadline)
            if imp_err is not None:
                reason = "Payload Too Large" if imp_err == 413 else "Request Timeout"
                writer.write(build_response(imp_err, reason, {"error": "import_rejected"}))
                await writer.drain()
                return
            writer.write(build_response(200, "OK", {"bytes": bytes_read}))
            await writer.drain()
            return

        writer.write(build_response(404, "Not Found", {"error": "not_found"}))
        await writer.drain()
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass
        if acquired:
            sem.release()


async def run_server(port: int) -> None:
    sem = asyncio.Semaphore(MAX_CONCURRENCY)
    tx_lock = asyncio.Lock()
    srv = await asyncio.start_server(
        lambda r, w: serve_connection(r, w, sem, tx_lock),
        host="127.0.0.1",
        port=port,
        backlog=SOCKET_BACKLOG,
    )
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="wallet.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    try:
        asyncio.run(run_server(args.port))
    except KeyboardInterrupt:
        pass
