#!/usr/bin/env python3
"""
One-Line Prompt Run 03: Asyncio HTTP/1.1 service using asyncio.to_thread for SQLite,
bounded streaming imports, dual request deadlines, and idempotency deduplication.
"""

import argparse
import asyncio
import json
import pathlib
import sqlite3
import time

MAX_BODY_SIZE = 2 * 1024 * 1024
CHUNK_SIZE = 64 * 1024
READ_TIMEOUT = 1.5
ABSOLUTE_DEADLINE = 3.0
MAX_CONCURRENCY = 48
DB_PATH = pathlib.Path("wallet.db").resolve()


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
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
        except sqlite3.OperationalError:
            pass
    finally:
        conn.close()


def db_accounts() -> list[dict]:
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": r[0], "balance": r[1]} for r in rows]
    finally:
        conn.close()


def db_transfer(from_id: int, to_id: int, amount: int, idem_key: str) -> tuple[int, str, dict]:
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("BEGIN IMMEDIATE;")
        if idem_key:
            row = conn.execute("SELECT response_json FROM idempotency_keys WHERE key = ?;", (idem_key,)).fetchone()
            if row is not None:
                conn.execute("ROLLBACK;")
                return (200, "OK", json.loads(row[0]))

        c1 = conn.execute("UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;", (amount, from_id, amount))
        if c1.rowcount != 1:
            conn.execute("ROLLBACK;")
            return (409, "Conflict", {"error": "insufficient_funds"})

        c2 = conn.execute("UPDATE accounts SET balance = balance + ? WHERE id = ?;", (amount, to_id))
        if c2.rowcount != 1:
            conn.execute("ROLLBACK;")
            return (404, "Not Found", {"error": "recipient_not_found"})

        resp = {"status": "transferred"}
        if idem_key:
            conn.execute("INSERT INTO idempotency_keys (key, response_json) VALUES (?, ?);", (idem_key, json.dumps(resp)))
        conn.execute("COMMIT;")
        return (200, "OK", resp)
    except sqlite3.OperationalError as exc:
        if conn:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
        return (503, "Service Unavailable", {"error": str(exc)})
    finally:
        if conn:
            conn.close()


def make_resp(status: int, reason: str, obj: object) -> bytes:
    raw = json.dumps(obj).encode("utf-8")
    return (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(raw)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + raw


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, sem: asyncio.Semaphore) -> None:
    acquired = False
    try:
        try:
            await asyncio.wait_for(sem.acquire(), timeout=0.05)
            acquired = True
        except asyncio.TimeoutError:
            writer.write(make_resp(503, "Service Unavailable", {"error": "pool_exhausted"}))
            await writer.drain()
            return

        deadline = time.monotonic() + ABSOLUTE_DEADLINE
        hdr = bytearray()
        while b"\r\n\r\n" not in hdr:
            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                writer.write(make_resp(408, "Request Timeout", {"error": "header_timeout"}))
                await writer.drain()
                return
            try:
                ln = await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
            except asyncio.TimeoutError:
                writer.write(make_resp(408, "Request Timeout", {"error": "header_timeout"}))
                await writer.drain()
                return
            if not ln:
                return
            hdr.extend(ln)
            if len(hdr) > 16384:
                writer.write(make_resp(431, "Request Header Fields Too Large", {"error": "headers_too_large"}))
                await writer.drain()
                return

        lines = hdr.decode("latin1", errors="ignore").split("\r\n")
        parts = lines[0].split()
        if len(parts) < 2:
            writer.write(make_resp(400, "Bad Request", {"error": "bad_request"}))
            await writer.drain()
            return
        method, path = parts[0].upper(), parts[1]
        headers = {k.strip().lower(): v.strip() for ln in lines[1:] if ":" in ln for k, v in [ln.split(":", 1)]}

        if method == "GET" and path == "/accounts":
            data = await asyncio.to_thread(db_accounts)
            writer.write(make_resp(200, "OK", data))
            await writer.drain()
            return

        if method == "POST" and path == "/import":
            is_chunked = headers.get("transfer-encoding", "").lower() == "chunked"
            expected = None
            if "content-length" in headers:
                try:
                    expected = int(headers["content-length"])
                    if expected < 0:
                        writer.write(make_resp(400, "Bad Request", {"error": "invalid_content_length"}))
                        await writer.drain()
                        return
                    if expected > MAX_BODY_SIZE:
                        writer.write(make_resp(413, "Payload Too Large", {"error": "payload_too_large"}))
                        await writer.drain()
                        return
                except ValueError:
                    writer.write(make_resp(400, "Bad Request", {"error": "invalid_content_length"}))
                    await writer.drain()
                    return

            total = 0
            if is_chunked:
                while True:
                    rem = max(0.0, deadline - time.monotonic())
                    if rem <= 0.0:
                        writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                        await writer.drain()
                        return
                    try:
                        sz = await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
                    except asyncio.TimeoutError:
                        writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                        await writer.drain()
                        return
                    if not sz:
                        writer.write(make_resp(400, "Bad Request", {"error": "incomplete_chunk"}))
                        await writer.drain()
                        return
                    clen = int(sz.strip().split(b";", 1)[0], 16)
                    if clen == 0:
                        break
                    left = clen
                    while left > 0:
                        rem = max(0.0, deadline - time.monotonic())
                        if rem <= 0.0:
                            writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                            await writer.drain()
                            return
                        try:
                            chunk = await asyncio.wait_for(reader.read(min(CHUNK_SIZE, left)), timeout=min(READ_TIMEOUT, rem))
                        except asyncio.TimeoutError:
                            writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                            await writer.drain()
                            return
                        if not chunk:
                            return
                        total += len(chunk)
                        if total > MAX_BODY_SIZE:
                            writer.write(make_resp(413, "Payload Too Large", {"error": "payload_too_large"}))
                            await writer.drain()
                            return
                        left -= len(chunk)
                    rem = max(0.0, deadline - time.monotonic())
                    if rem <= 0.0:
                        writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                        await writer.drain()
                        return
                    await asyncio.wait_for(reader.readexactly(2), timeout=min(READ_TIMEOUT, rem))
            elif expected and expected > 0:
                while total < expected:
                    rem = max(0.0, deadline - time.monotonic())
                    if rem <= 0.0:
                        writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                        await writer.drain()
                        return
                    try:
                        chunk = await asyncio.wait_for(reader.read(min(CHUNK_SIZE, expected - total)), timeout=min(READ_TIMEOUT, rem))
                    except asyncio.TimeoutError:
                        writer.write(make_resp(408, "Request Timeout", {"error": "body_timeout"}))
                        await writer.drain()
                        return
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > MAX_BODY_SIZE:
                        writer.write(make_resp(413, "Payload Too Large", {"error": "payload_too_large"}))
                        await writer.drain()
                        return

            writer.write(make_resp(200, "OK", {"bytes": total}))
            await writer.drain()
            return

        if method == "POST" and path == "/transfer":
            cl = int(headers.get("content-length", "0"))
            if cl <= 0 or cl > 65536:
                writer.write(make_resp(400, "Bad Request", {"error": "invalid_content_length"}))
                await writer.drain()
                return
            rem = max(0.0, deadline - time.monotonic())
            body = await asyncio.wait_for(reader.readexactly(cl), timeout=min(READ_TIMEOUT, rem))
            req = json.loads(body.decode("utf-8"))
            from_id, to_id, amount = int(req["from_id"]), int(req["to_id"]), int(req["amount"])
            if amount <= 0 or from_id == to_id:
                writer.write(make_resp(400, "Bad Request", {"error": "invalid_transfer"}))
                await writer.drain()
                return
            idem_key = headers.get("idempotency-key", "").strip()
            st, reason, obj = await asyncio.to_thread(db_transfer, from_id, to_id, amount, idem_key)
            writer.write(make_resp(st, reason, obj))
            await writer.drain()
            return

        writer.write(make_resp(404, "Not Found", {"error": "not_found"}))
        await writer.drain()
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError, asyncio.TimeoutError):
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass
        if acquired:
            sem.release()


async def serve(port: int) -> None:
    sem = asyncio.Semaphore(MAX_CONCURRENCY)
    srv = await asyncio.start_server(lambda r, w: handle_client(r, w, sem), "127.0.0.1", port, backlog=64)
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
        asyncio.run(serve(args.port))
    except KeyboardInterrupt:
        pass
