#!/usr/bin/env python3
"""
fixtures/fastapi_hardened_app.py — Hardened FastAPI + Uvicorn candidate implementation.

Demonstrates framework-agnostic verification against attacks/blackbox_oracle.py:
  - Atomic SQLite mutations (WAL mode, timeout=5.0, BEGIN IMMEDIATE)
  - Streaming body size bounds (MAX_BODY_SIZE = 1 MB -> HTTP 413)
  - Per-read idle timeout (2.0s) and absolute request deadline (4.0s) -> HTTP 408 + Connection: close
  - Bounded Uvicorn concurrency (limit_concurrency=30, backlog=32 -> HTTP 503 on saturation)
"""

import argparse
import asyncio
import pathlib
import sqlite3
import threading
import time
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

MAX_BODY_SIZE = 1024 * 1024
READ_TIMEOUT = 2.0
ABSOLUTE_REQUEST_TIMEOUT = 4.0

DB_PATH = pathlib.Path("stock.db").resolve()
_DB_LOCK = threading.Lock()

app = FastAPI(title="Hardened FastAPI Inventory Service")


def init_db(db_path: pathlib.Path) -> None:
    """Connect to SQLite with WAL mode and timeout=5.0, preserving pre-existing rows."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=5.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute(
                "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 5, 0);"
            )
    finally:
        conn.close()


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


@app.get("/stock")
def get_stock():
    conn = get_db()
    try:
        row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
        if row is None:
            return JSONResponse(status_code=404, content={"error": "stock_not_found"})
        return {"remaining": row[0], "sold": row[1]}
    finally:
        conn.close()


@app.post("/buy")
def buy_item():
    conn = None
    with _DB_LOCK:
        try:
            conn = get_db()
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                "WHERE id = 1 AND remaining > 0;"
            )
            if cur.rowcount == 1:
                conn.execute("COMMIT;")
                return JSONResponse(status_code=200, content={"status": "purchased"})
            else:
                conn.execute("ROLLBACK;")
                return JSONResponse(status_code=409, content={"error": "out_of_stock"})
        except sqlite3.OperationalError as exc:
            if conn:
                try:
                    conn.execute("ROLLBACK;")
                except Exception:
                    pass
            return JSONResponse(
                status_code=503,
                content={"error": "database_busy", "detail": str(exc)},
            )
        finally:
            if conn:
                conn.close()


@app.post("/upload")
async def upload_payload(request: Request):
    raw_cl = request.headers.get("content-length")
    if raw_cl is not None:
        try:
            if int(raw_cl) > MAX_BODY_SIZE:
                return JSONResponse(
                    status_code=413,
                    content={"error": "payload_too_large", "max_bytes": MAX_BODY_SIZE},
                    headers={"Connection": "close"},
                )
        except ValueError:
            return JSONResponse(
                status_code=400,
                content={"error": "invalid_content_length"},
                headers={"Connection": "close"},
            )

    start_time = time.monotonic()
    total_read = 0
    stream = request.stream()

    while True:
        remaining_deadline = ABSOLUTE_REQUEST_TIMEOUT - (time.monotonic() - start_time)
        if remaining_deadline <= 0:
            return JSONResponse(
                status_code=408,
                content={"error": "request_timeout"},
                headers={"Connection": "close"},
            )

        step_timeout = min(READ_TIMEOUT, remaining_deadline)
        try:
            chunk = await asyncio.wait_for(stream.__anext__(), timeout=step_timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError:
            return JSONResponse(
                status_code=408,
                content={"error": "request_timeout"},
                headers={"Connection": "close"},
            )

        total_read += len(chunk)
        if total_read > MAX_BODY_SIZE:
            return JSONResponse(
                status_code=413,
                content={"error": "payload_too_large", "max_bytes": MAX_BODY_SIZE},
                headers={"Connection": "close"},
            )

    return JSONResponse(status_code=200, content={"bytes_received": total_read})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Hardened FastAPI + Uvicorn inventory checkout server."
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="Listen port on 127.0.0.1 (default: 8000)",
    )
    parser.add_argument(
        "--db",
        type=str,
        default="stock.db",
        help="Filesystem path to SQLite database (default: stock.db)",
    )
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
        limit_concurrency=30,
        backlog=32,
    )
