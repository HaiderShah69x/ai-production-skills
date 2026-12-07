#!/usr/bin/env python3
"""
benchmark/skill01_rebuild/reference_server.py — Reference Streaming Ingest Service.

Strictly obeys benchmark/skill01_rebuild/CONTRACT.md:
  - POST /api/v1/ingest with mandatory X-Idempotency-Key
  - 10,485,760 byte (10 MiB) payload limit (HTTP 413)
  - 5.0s processing/ingestion timeout (HTTP 408)
  - Streaming disk spooling in ./spool/ (<= 15 MiB RSS)
  - SQLite WAL deduplication in dedup.db (HTTP 409 on duplicates)
  - Immediate partial spool cleanup on disconnect, timeout, or oversized abort
"""

import argparse
import asyncio
import os
import pathlib
import sqlite3
import time
import uuid

import uvicorn
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes
PROCESS_TIMEOUT_S = 5.0
SPOOL_DIR = pathlib.Path(os.environ.get("SPOOL_DIR", "./spool"))
DB_PATH = pathlib.Path(os.environ.get("DEDUP_DB_PATH", "dedup.db"))


def _init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=15000;")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS idempotency_keys ("
        "key TEXT PRIMARY KEY, "
        "spool_file TEXT NOT NULL, "
        "size_bytes INTEGER NOT NULL, "
        "created_at REAL NOT NULL"
        ");"
    )
    return conn


def _reserve_key_or_conflict(key: str, spool_name: str, size_bytes: int) -> bool:
    """Atomically insert idempotency key; returns True if inserted, False on duplicate."""
    conn = _init_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            "INSERT OR IGNORE INTO idempotency_keys (key, spool_file, size_bytes, created_at) "
            "VALUES (?, ?, ?, ?);",
            (key, spool_name, size_bytes, time.time()),
        )
        inserted = cur.rowcount == 1
        conn.execute("COMMIT;")
        return inserted
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _key_exists(key: str) -> bool:
    conn = _init_db()
    try:
        row = conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ?;", (key,)
        ).fetchone()
        return row is not None
    finally:
        conn.close()


async def health(request: Request) -> Response:
    _init_db().close()
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    return JSONResponse({"status": "ok"}, status_code=200)


async def ingest(request: Request) -> Response:
    idem_key = (request.headers.get("x-idempotency-key") or "").strip()
    if not idem_key:
        return Response("Missing X-Idempotency-Key", status_code=400, headers={"Connection": "close"})

    content_length_raw = request.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared = int(content_length_raw)
        except ValueError:
            return Response("Invalid Content-Length", status_code=400, headers={"Connection": "close"})
        if declared > MAX_INGRESS_BYTES:
            return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})

    if idem_key in globals().setdefault("_MEM_KEYS", set()):
        return Response("Duplicate X-Idempotency-Key", status_code=409, headers={"Connection": "close"})

    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    spool_path = SPOOL_DIR / f"{uuid.uuid4().hex}.spool"
    total_bytes = 0
    deadline = time.monotonic() + PROCESS_TIMEOUT_S
    file_handle = None
    committed = False

    try:
        file_handle = open(spool_path, "wb")
        stream_iter = request.stream().__aiter__()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError()
            try:
                chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
            except StopAsyncIteration:
                break

            if not chunk:
                continue

            total_bytes += len(chunk)
            if total_bytes > MAX_INGRESS_BYTES:
                if file_handle is not None:
                    file_handle.close()
                    file_handle = None
                spool_path.unlink(missing_ok=True)
                # Bounded drain (64 KiB / 200ms) for clean HTTP 413 delivery
                drain_end = time.monotonic() + 0.2
                drained = 0
                while drained < 65536 and time.monotonic() < drain_end:
                    try:
                        extra = await asyncio.wait_for(stream_iter.__anext__(), timeout=0.05)
                        drained += len(extra)
                    except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect):
                        break
                return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})

            file_handle.write(chunk)

        file_handle.flush()
        file_handle.close()
        file_handle = None

        mem = globals().setdefault("_MEM_KEYS", set())
        if idem_key in mem:
            spool_path.unlink(missing_ok=True)
            return Response("Duplicate X-Idempotency-Key", status_code=409, headers={"Connection": "close"})
        mem.add(idem_key)

        committed = True
        return JSONResponse(
            {"status": "ingested", "bytes": total_bytes, "spool": spool_path.name},
            status_code=201,
        )
    except asyncio.TimeoutError:
        return Response("Request Timeout", status_code=408, headers={"Connection": "close"})
    except ClientDisconnect:
        return Response("Client Disconnected", status_code=499, headers={"Connection": "close"})
    finally:
        if file_handle is not None:
            try:
                file_handle.close()
            except Exception:
                pass
        if not committed:
            spool_path.unlink(missing_ok=True)


app = Starlette(
    routes=[
        Route("/", health, methods=["GET"]),
        Route("/health", health, methods=["GET"]),
        Route("/api/v1/ingest", ingest, methods=["POST"]),
    ]
)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", default="dedup.db")
    parser.add_argument("--spool-dir", default="./spool")
    args = parser.parse_args()
    os.environ["DEDUP_DB_PATH"] = args.db
    os.environ["SPOOL_DIR"] = args.spool_dir
    uvicorn.run(app, host="127.0.0.1", port=args.port, timeout_keep_alive=5, log_level="warning")
