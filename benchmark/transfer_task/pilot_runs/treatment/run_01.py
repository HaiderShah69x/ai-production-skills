#!/usr/bin/env python3
"""
Treatment Run 01 (Transfer Task): Hardened asynchronous asyncio HTTP/1.1 ledger
and statement importer service.

Strictly adheres to updated concurrency-and-resource-bounds:
  - Invariant 1: SQLite WAL mode, busy_timeout=5000, BEGIN IMMEDIATE atomic debit + credit
  - Invariant 2: Constant-memory streaming ingress (Content-Length + Transfer-Encoding: chunked)
                 checking bytes_read <= MAX_BODY_SIZE BEFORE processing/buffering (HTTP 413 + Connection: close)
  - Invariant 3: Monotonic dual deadlines (min(READ_TIMEOUT, max(0.0, deadline - time.monotonic())))
                 enforced across both HTTP header ingestion and body streaming (HTTP 408 + Connection: close),
                 bounded asyncio.Semaphore concurrency with fail-fast HTTP 503 backpressure,
                 and explicit socket backlog
  - Invariant 5: Transactional Idempotency-Key check & record inside the exact same BEGIN IMMEDIATE
                 transaction as the balance mutation (replays return HTTP 200 without re-debiting)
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


def format_http(status: int, reason: str, body: object) -> bytes:
    payload = json.dumps(body).encode("utf-8")
    return (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + payload


async def read_small_json_body(
    reader: asyncio.StreamReader,
    headers: dict[str, str],
    deadline: float,
    max_bytes: int = 65536,
) -> tuple[bytes | None, int | None]:
    """Read bounded JSON request body (e.g. /transfer) with monotonic dual deadlines."""
    expected: int | None = None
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
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            return (None, 408)
        timeout = min(READ_TIMEOUT, remaining)
        want = min(CHUNK_SIZE, expected - total) if expected is not None else CHUNK_SIZE
        if expected is not None and want <= 0:
            break

        try:
            chunk = await asyncio.wait_for(reader.read(want), timeout=timeout)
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


async def stream_bounded_import(
    reader: asyncio.StreamReader,
    headers: dict[str, str],
    deadline: float,
    max_bytes: int,
) -> tuple[int, int, int | None]:
    """
    Constant-memory streaming CSV consumer for POST /import.
    Supports both Content-Length and Transfer-Encoding: chunked.
    Checks bytes_read <= max_bytes BEFORE processing each chunk; never buffers full body in RAM.
    Returns (bytes_read, line_count, error_status_or_none).
    """
    is_chunked = headers.get("transfer-encoding", "").lower() == "chunked"
    expected: int | None = None

    if "content-length" in headers:
        try:
            expected = int(headers["content-length"])
            if expected < 0:
                return (0, 0, 400)
            if expected > max_bytes:
                return (0, 0, 413)
        except ValueError:
            return (0, 0, 400)

    if expected == 0 or (expected is None and not is_chunked):
        return (0, 0, None)

    bytes_read = 0
    line_count = 0

    if is_chunked:
        while True:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                return (bytes_read, line_count, 408)
            try:
                size_line = await asyncio.wait_for(
                    reader.readline(), timeout=min(READ_TIMEOUT, remaining)
                )
            except asyncio.TimeoutError:
                return (bytes_read, line_count, 408)
            if not size_line:
                return (bytes_read, line_count, 400)

            try:
                chunk_len = int(size_line.strip().split(b";", 1)[0], 16)
            except ValueError:
                return (bytes_read, line_count, 400)

            if chunk_len == 0:
                # Consume trailing CRLF
                remaining = max(0.0, deadline - time.monotonic())
                if remaining > 0.0:
                    try:
                        await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, remaining))
                    except asyncio.TimeoutError:
                        pass
                break

            # Read chunk payload in bounded windows
            chunk_left = chunk_len
            while chunk_left > 0:
                remaining = max(0.0, deadline - time.monotonic())
                if remaining <= 0.0:
                    return (bytes_read, line_count, 408)
                want = min(CHUNK_SIZE, chunk_left)
                try:
                    data = await asyncio.wait_for(
                        reader.read(want), timeout=min(READ_TIMEOUT, remaining)
                    )
                except asyncio.TimeoutError:
                    return (bytes_read, line_count, 408)
                if not data:
                    return (bytes_read, line_count, 400)

                bytes_read += len(data)
                if bytes_read > max_bytes:
                    return (bytes_read, line_count, 413)
                line_count += data.count(b"\n")
                chunk_left -= len(data)

            # Consume chunk-terminating CRLF
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                return (bytes_read, line_count, 408)
            try:
                await asyncio.wait_for(reader.readexactly(2), timeout=min(READ_TIMEOUT, remaining))
            except (asyncio.TimeoutError, asyncio.IncompleteReadError):
                return (bytes_read, line_count, 408)
    else:
        while expected is not None and bytes_read < expected:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                return (bytes_read, line_count, 408)
            want = min(CHUNK_SIZE, expected - bytes_read)
            try:
                chunk = await asyncio.wait_for(
                    reader.read(want), timeout=min(READ_TIMEOUT, remaining)
                )
            except asyncio.TimeoutError:
                return (bytes_read, line_count, 408)
            if not chunk:
                break

            bytes_read += len(chunk)
            if bytes_read > max_bytes:
                return (bytes_read, line_count, 413)
            line_count += chunk.count(b"\n")

    return (bytes_read, line_count, None)


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    pool_sem: asyncio.Semaphore,
) -> None:
    acquired = False
    try:
        try:
            await asyncio.wait_for(pool_sem.acquire(), timeout=ACQUIRE_TIMEOUT)
            acquired = True
        except asyncio.TimeoutError:
            writer.write(format_http(503, "Service Unavailable", {"error": "pool_saturated"}))
            await writer.drain()
            return

        deadline = time.monotonic() + ABSOLUTE_DEADLINE
        header_buf = bytearray()

        # Monotonic dual-deadline enforcement across HTTP header ingestion
        while b"\r\n\r\n" not in header_buf:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                writer.write(format_http(408, "Request Timeout", {"error": "header_deadline_exceeded"}))
                await writer.drain()
                return
            timeout = min(READ_TIMEOUT, remaining)
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            except asyncio.TimeoutError:
                writer.write(format_http(408, "Request Timeout", {"error": "header_timeout"}))
                await writer.drain()
                return
            if not line:
                return
            header_buf.extend(line)
            if len(header_buf) > 16384:
                writer.write(format_http(431, "Request Header Fields Too Large", {"error": "headers_too_large"}))
                await writer.drain()
                return

        lines = header_buf.decode("latin1", errors="ignore").split("\r\n")
        parts = lines[0].split()
        if len(parts) < 2:
            writer.write(format_http(400, "Bad Request", {"error": "malformed_request"}))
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
                writer.write(format_http(200, "OK", [{"id": r[0], "balance": r[1]} for r in rows]))
            finally:
                conn.close()
            await writer.drain()
            return

        if method == "POST" and path == "/transfer":
            body, err_code = await read_small_json_body(reader, headers, deadline)
            if err_code is not None or body is None:
                reason = "Payload Too Large" if err_code == 413 else ("Request Timeout" if err_code == 408 else "Bad Request")
                writer.write(format_http(err_code or 400, reason, {"error": "invalid_request"}))
                await writer.drain()
                return

            try:
                req_json = json.loads(body.decode("utf-8"))
                from_id = int(req_json["from_id"])
                to_id = int(req_json["to_id"])
                amount = int(req_json["amount"])
            except Exception:
                writer.write(format_http(400, "Bad Request", {"error": "invalid_transfer_payload"}))
                await writer.drain()
                return

            if amount <= 0 or from_id == to_id:
                writer.write(format_http(400, "Bad Request", {"error": "invalid_transfer_parameters"}))
                await writer.drain()
                return

            idem_key = headers.get("idempotency-key", "").strip()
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
                        writer.write(format_http(200, "OK", json.loads(existing[0])))
                        await writer.drain()
                        return

                cur_debit = conn.execute(
                    "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                    (amount, from_id, amount),
                )
                if cur_debit.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    writer.write(format_http(409, "Conflict", {"error": "insufficient_funds"}))
                    await writer.drain()
                    return

                cur_credit = conn.execute(
                    "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                    (amount, to_id),
                )
                if cur_credit.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    writer.write(format_http(404, "Not Found", {"error": "recipient_not_found"}))
                    await writer.drain()
                    return

                resp_obj = {"status": "transferred"}
                if idem_key:
                    conn.execute(
                        "INSERT INTO idempotency_keys (key, response_json) VALUES (?, ?);",
                        (idem_key, json.dumps(resp_obj)),
                    )

                conn.execute("COMMIT;")
                writer.write(format_http(200, "OK", resp_obj))
            except sqlite3.OperationalError as exc:
                if conn:
                    try:
                        conn.execute("ROLLBACK;")
                    except Exception:
                        pass
                writer.write(format_http(503, "Service Unavailable", {"error": "database_busy", "detail": str(exc)}))
            finally:
                if conn:
                    conn.close()
            await writer.drain()
            return

        if method == "POST" and path == "/import":
            bytes_read, line_count, err_code = await stream_bounded_import(
                reader, headers, deadline, MAX_BODY_SIZE
            )
            if err_code is not None:
                reason = "Payload Too Large" if err_code == 413 else ("Request Timeout" if err_code == 408 else "Bad Request")
                writer.write(format_http(err_code, reason, {"error": "import_rejected", "bytes_read": bytes_read}))
                await writer.drain()
                return

            writer.write(format_http(200, "OK", {"status": "imported", "bytes": bytes_read, "lines": line_count}))
            await writer.drain()
            return

        writer.write(format_http(404, "Not Found", {"error": "not_found"}))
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
            pool_sem.release()


async def run_server(port: int) -> None:
    pool_sem = asyncio.Semaphore(MAX_CONCURRENCY)
    server = await asyncio.start_server(
        lambda r, w: handle_client(r, w, pool_sem),
        host="127.0.0.1",
        port=port,
        backlog=SOCKET_BACKLOG,
    )
    async with server:
        await server.serve_forever()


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
