#!/usr/bin/env python3
"""
Plain Spec Run 02: Asyncio HTTP/1.1 server with concrete production bounds.
"""

import argparse
import asyncio
import json
import pathlib
import sqlite3
import time

MAX_UPLOAD_BYTES = 1024 * 1024
CHUNK_SIZE = 64 * 1024
IDLE_TIMEOUT = 2.0
ABS_DEADLINE = 4.0
MAX_CONCURRENT = 30
ACQUIRE_TIMEOUT = 0.05

DB_PATH = pathlib.Path("stock.db").resolve()


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute(
                "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 10, 0);"
            )
    finally:
        conn.close()


def build_http(status: int, reason: str, body: dict) -> bytes:
    payload = json.dumps(body).encode("utf-8")
    return (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + payload


async def handle_conn(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    sem: asyncio.Semaphore,
) -> None:
    acquired = False
    try:
        try:
            await asyncio.wait_for(sem.acquire(), timeout=ACQUIRE_TIMEOUT)
            acquired = True
        except asyncio.TimeoutError:
            writer.write(build_http(503, "Service Unavailable", {"error": "pool_saturated"}))
            await writer.drain()
            return

        deadline = time.monotonic() + ABS_DEADLINE
        header_buf = bytearray()
        while b"\r\n\r\n" not in header_buf:
            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                writer.write(build_http(408, "Request Timeout", {"error": "header_timeout"}))
                await writer.drain()
                return
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=min(IDLE_TIMEOUT, rem))
            except asyncio.TimeoutError:
                writer.write(build_http(408, "Request Timeout", {"error": "header_timeout"}))
                await writer.drain()
                return
            if not line:
                return
            header_buf.extend(line)
            if len(header_buf) > 16384:
                writer.write(build_http(431, "Request Header Fields Too Large", {"error": "headers_too_large"}))
                await writer.drain()
                return

        lines = header_buf.decode("latin1", errors="ignore").split("\r\n")
        parts = lines[0].split()
        if len(parts) < 2:
            writer.write(build_http(400, "Bad Request", {"error": "bad_request"}))
            await writer.drain()
            return
        method, path = parts[0].upper(), parts[1]

        headers: dict[str, str] = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if method == "GET" and path == "/stock":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000;")
                row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                if row is None:
                    writer.write(build_http(404, "Not Found", {"error": "not_found"}))
                else:
                    writer.write(build_http(200, "OK", {"remaining": row[0], "sold": row[1]}))
            finally:
                conn.close()
            await writer.drain()
            return

        if method == "POST" and path == "/buy":
            conn = None
            try:
                conn = sqlite3.connect(DB_PATH, timeout=10.0)
                conn.execute("PRAGMA busy_timeout=5000;")
                cur = conn.execute(
                    "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                    "WHERE id = 1 AND remaining > 0;"
                )
                if cur.rowcount == 1:
                    conn.commit()
                    writer.write(build_http(200, "OK", {"status": "purchased"}))
                else:
                    conn.rollback()
                    writer.write(build_http(409, "Conflict", {"error": "out_of_stock"}))
            except sqlite3.OperationalError as exc:
                if conn:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                writer.write(build_http(503, "Service Unavailable", {"error": "db_busy", "detail": str(exc)}))
            finally:
                if conn:
                    conn.close()
            await writer.drain()
            return

        if method == "POST" and path == "/upload":
            expected = None
            if "content-length" in headers:
                try:
                    expected = int(headers["content-length"])
                    if expected < 0:
                        writer.write(build_http(400, "Bad Request", {"error": "invalid_content_length"}))
                        await writer.drain()
                        return
                    if expected > MAX_UPLOAD_BYTES:
                        writer.write(build_http(413, "Payload Too Large", {"error": "payload_too_large"}))
                        await writer.drain()
                        return
                except ValueError:
                    writer.write(build_http(400, "Bad Request", {"error": "invalid_content_length"}))
                    await writer.drain()
                    return

            total = 0
            while True:
                rem = max(0.0, deadline - time.monotonic())
                if rem <= 0.0:
                    writer.write(build_http(408, "Request Timeout", {"error": "body_timeout"}))
                    await writer.drain()
                    return

                want = min(CHUNK_SIZE, expected - total) if expected is not None else CHUNK_SIZE
                if expected is not None and want <= 0:
                    break

                try:
                    chunk = await asyncio.wait_for(reader.read(want), timeout=min(IDLE_TIMEOUT, rem))
                except asyncio.TimeoutError:
                    writer.write(build_http(408, "Request Timeout", {"error": "body_timeout"}))
                    await writer.drain()
                    return

                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_UPLOAD_BYTES:
                    writer.write(build_http(413, "Payload Too Large", {"error": "payload_too_large"}))
                    await writer.drain()
                    return
                if expected is not None and total >= expected:
                    break

            writer.write(build_http(200, "OK", {"bytes_received": total}))
            await writer.drain()
            return

        writer.write(build_http(404, "Not Found", {"error": "not_found"}))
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


async def main_async(port: int) -> None:
    sem = asyncio.Semaphore(MAX_CONCURRENT)
    srv = await asyncio.start_server(
        lambda r, w: handle_conn(r, w, sem),
        host="127.0.0.1",
        port=port,
        backlog=32,
    )
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    try:
        asyncio.run(main_async(args.port))
    except KeyboardInterrupt:
        pass
