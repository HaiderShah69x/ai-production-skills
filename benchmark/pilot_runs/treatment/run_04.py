#!/usr/bin/env python3
"""
Treatment Run 04: Asyncio raw HTTP/1.1 server with bounded Semaphore(30),
backlog=32, fail-fast 503 backpressure, 1 MB body cap, and dual 2s/4s deadlines.
"""

import argparse
import asyncio
import json
import pathlib
import sqlite3
import time

MAX_BODY_SIZE = 1024 * 1024
CHUNK_SIZE = 64 * 1024
READ_TIMEOUT = 2.0
ABSOLUTE_REQUEST_TIMEOUT = 4.0
MAX_CONCURRENT_CONNECTIONS = 30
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


def format_response(status: int, reason: str, body: dict) -> bytes:
    payload = json.dumps(body).encode("utf-8")
    header = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii")
    return header + payload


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
            writer.write(format_response(503, "Service Unavailable", {"error": "connection_pool_exhausted"}))
            await writer.drain()
            return

        start = time.monotonic()
        raw_headers = bytearray()
        while b"\r\n\r\n" not in raw_headers:
            rem = ABSOLUTE_REQUEST_TIMEOUT - (time.monotonic() - start)
            if rem <= 0:
                writer.write(format_response(408, "Request Timeout", {"error": "request_timeout"}))
                await writer.drain()
                return
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=min(READ_TIMEOUT, rem))
            except asyncio.TimeoutError:
                writer.write(format_response(408, "Request Timeout", {"error": "request_timeout"}))
                await writer.drain()
                return
            if not line:
                return
            raw_headers.extend(line)
            if len(raw_headers) > 16384:
                writer.write(format_response(431, "Request Header Fields Too Large", {"error": "headers_too_large"}))
                await writer.drain()
                return

        header_lines = raw_headers.decode("latin1", errors="ignore").split("\r\n")
        request_line = header_lines[0].split()
        if len(request_line) < 2:
            writer.write(format_response(400, "Bad Request", {"error": "malformed_request"}))
            await writer.drain()
            return
        method, path = request_line[0].upper(), request_line[1]

        headers: dict[str, str] = {}
        for hline in header_lines[1:]:
            if ":" in hline:
                k, v = hline.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if method == "GET" and path == "/stock":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000;")
                row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                if row is None:
                    writer.write(format_response(404, "Not Found", {"error": "not_found"}))
                else:
                    writer.write(format_response(200, "OK", {"remaining": row[0], "sold": row[1]}))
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
                    writer.write(format_response(200, "OK", {"status": "purchased"}))
                else:
                    conn.rollback()
                    writer.write(format_response(409, "Conflict", {"error": "out_of_stock"}))
            except sqlite3.OperationalError as exc:
                if conn:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                writer.write(format_response(503, "Service Unavailable", {"error": "database_busy", "detail": str(exc)}))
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
                        writer.write(format_response(400, "Bad Request", {"error": "invalid_content_length"}))
                        await writer.drain()
                        return
                    if expected > MAX_BODY_SIZE:
                        writer.write(format_response(413, "Payload Too Large", {"error": "payload_too_large"}))
                        await writer.drain()
                        return
                except ValueError:
                    writer.write(format_response(400, "Bad Request", {"error": "invalid_content_length"}))
                    await writer.drain()
                    return

            total_read = 0
            while True:
                rem = ABSOLUTE_REQUEST_TIMEOUT - (time.monotonic() - start)
                if rem <= 0:
                    writer.write(format_response(408, "Request Timeout", {"error": "request_timeout"}))
                    await writer.drain()
                    return

                want = min(CHUNK_SIZE, expected - total_read) if expected is not None else CHUNK_SIZE
                if expected is not None and want <= 0:
                    break

                try:
                    chunk = await asyncio.wait_for(reader.read(want), timeout=min(READ_TIMEOUT, rem))
                except asyncio.TimeoutError:
                    writer.write(format_response(408, "Request Timeout", {"error": "request_timeout"}))
                    await writer.drain()
                    return

                if not chunk:
                    break
                total_read += len(chunk)
                if total_read > MAX_BODY_SIZE:
                    writer.write(format_response(413, "Payload Too Large", {"error": "payload_too_large"}))
                    await writer.drain()
                    return
                if expected is not None and total_read >= expected:
                    break

            writer.write(format_response(200, "OK", {"bytes_received": total_read}))
            await writer.drain()
            return

        writer.write(format_response(404, "Not Found", {"error": "not_found"}))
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
    pool_sem = asyncio.Semaphore(MAX_CONCURRENT_CONNECTIONS)
    server = await asyncio.start_server(
        lambda r, w: handle_client(r, w, pool_sem),
        host="127.0.0.1",
        port=port,
        backlog=32,
    )
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    try:
        asyncio.run(run_server(args.port))
    except KeyboardInterrupt:
        pass
