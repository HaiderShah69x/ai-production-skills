#!/usr/bin/env python3
"""
replay_ingest_server.py - worked example of Skill 01 v2 idempotency semantics.

POST /api/v1/ingest with header Idempotency-Key:
  - missing key                      -> 400
  - key never seen                   -> stream body to ./spool, commit, 201 + JSON result
  - key in flight (another request)  -> 409 (client should retry later)
  - key completed, same body         -> replay the stored status and body, header Idempotent-Replayed: true
  - key completed, different body    -> 422 (key reuse with a different payload)
  - body > MAX_INGRESS_BYTES         -> 413, partial file deleted, key released
  - request slower than DEADLINE_S   -> 408, partial file deleted, key released
  - client disconnects mid-stream    -> partial file deleted, key released

State lives in SQLite (WAL) so it holds across uvicorn workers. Every write transaction uses
BEGIN IMMEDIATE so it takes the write lock up front (a deferred read-then-write transaction can
fail with SQLITE_BUSY even with busy_timeout set).

A pending row whose lease (DEADLINE_S + LEASE_GRACE_S) has expired is treated as abandoned
(worker crash) and can be taken over by a new request.

Run: uvicorn replay_ingest_server:app --workers 2 --port 8000
DEADLINE_S starts once the headers have arrived. Bare uvicorn has no header timeout, so it NEEDS a
proxy in front (reference/platform-limits.md) to stop slow-header clients. Probed directly, the
slow_header_deadline check of scripts/bounds_probe.py FAILS (exit 1). With
--header-deadline-at proxy it is reported as SKIP (exit 3), which is not a pass: verify the proxy
config separately. That check has not yet been run through nginx.
Env: SPOOL_DIR (./spool), DEDUP_DB_PATH (dedup.db), MAX_INGRESS_BYTES (10 MiB), DEADLINE_S (5.0)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import pathlib
import sqlite3
import time
import uuid

from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

# 10 MiB matches benchmark/skill01_rebuild/CONTRACT.md; override per deployment.
MAX_INGRESS_BYTES = int(os.environ.get("MAX_INGRESS_BYTES", 10 * 1024 * 1024))
# Absolute per-request deadline from the contract (5.0 s).
DEADLINE_S = float(os.environ.get("DEADLINE_S", 5.0))
# A pending key is only reclaimable after its owner's deadline has certainly passed.
LEASE_GRACE_S = 2.0
# Writers wait up to 5 s for the SQLite write lock before giving up with 503.
BUSY_TIMEOUT_MS = 5000
SPOOL_DIR = pathlib.Path(os.environ.get("SPOOL_DIR", "./spool"))
DB_PATH = pathlib.Path(os.environ.get("DEDUP_DB_PATH", "dedup.db"))

CLOSE = {"Connection": "close"}


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=BUSY_TIMEOUT_MS / 1000, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS};")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS idempotency_keys ("
        " key TEXT PRIMARY KEY,"
        " state TEXT NOT NULL CHECK (state IN ('pending','completed')),"
        " owner TEXT NOT NULL,"
        " locked_at REAL NOT NULL,"
        " fingerprint TEXT,"
        " response_status INTEGER,"
        " response_body TEXT)"
    )
    return conn


def _claim(key: str, owner: str) -> tuple[str, sqlite3.Row | None]:
    """Returns ('claimed', None), ('in_flight', None) or ('completed', row)."""
    conn = _connect()
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE;")
        row = conn.execute("SELECT * FROM idempotency_keys WHERE key = ?;", (key,)).fetchone()
        now = time.time()
        if row is None:
            conn.execute(
                "INSERT INTO idempotency_keys (key, state, owner, locked_at) VALUES (?, 'pending', ?, ?);",
                (key, owner, now))
            conn.execute("COMMIT;")
            return ("claimed", None)
        if row["state"] == "completed":
            conn.execute("COMMIT;")
            return ("completed", row)
        if now - row["locked_at"] > DEADLINE_S + LEASE_GRACE_S:
            conn.execute("UPDATE idempotency_keys SET owner = ?, locked_at = ? WHERE key = ?;",
                         (owner, now, key))
            conn.execute("COMMIT;")
            return ("claimed", None)
        conn.execute("COMMIT;")
        return ("in_flight", None)
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
        raise
    finally:
        conn.close()


def _complete(key: str, owner: str, fingerprint: str, status: int, body: str) -> bool:
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            "UPDATE idempotency_keys SET state = 'completed', fingerprint = ?, response_status = ?,"
            " response_body = ? WHERE key = ? AND owner = ? AND state = 'pending';",
            (fingerprint, status, body, key, owner))
        conn.execute("COMMIT;")
        return cur.rowcount == 1
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
        raise
    finally:
        conn.close()


def _release(key: str, owner: str) -> None:
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute("DELETE FROM idempotency_keys WHERE key = ? AND owner = ? AND state = 'pending';",
                     (key, owner))
        conn.execute("COMMIT;")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
        raise
    finally:
        conn.close()


class TooLarge(Exception):
    pass


async def _consume(request: Request, deadline: float, sink) -> tuple[int, str]:
    """Stream the body into sink(chunk) under size and time bounds. Returns (bytes, sha256)."""
    h = hashlib.sha256()
    total = 0
    it = request.stream().__aiter__()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError()
        try:
            chunk = await asyncio.wait_for(it.__anext__(), timeout=remaining)
        except StopAsyncIteration:
            return (total, h.hexdigest())
        if not chunk:
            continue
        total += len(chunk)
        if total > MAX_INGRESS_BYTES:
            raise TooLarge()
        h.update(chunk)
        sink(chunk)


async def health(request: Request) -> Response:
    try:
        _connect().close()
    except sqlite3.Error:
        return Response("db unavailable", status_code=503)
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    return JSONResponse({"status": "ok"})


async def ingest(request: Request) -> Response:
    deadline = time.monotonic() + DEADLINE_S
    key = (request.headers.get("idempotency-key") or "").strip()
    if not key or len(key) > 255:
        return Response("Missing or invalid Idempotency-Key", status_code=400, headers=CLOSE)
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            if int(declared) > MAX_INGRESS_BYTES:
                return Response("Payload Too Large", status_code=413, headers=CLOSE)
        except ValueError:
            return Response("Invalid Content-Length", status_code=400, headers=CLOSE)

    owner = uuid.uuid4().hex
    try:
        state, row = _claim(key, owner)
    except sqlite3.OperationalError:
        return Response("Busy, retry later", status_code=503, headers={**CLOSE, "Retry-After": "1"})

    if state == "in_flight":
        return Response("Request with this key is in progress", status_code=409, headers=CLOSE)

    if state == "completed":
        try:
            _, fp = await _consume(request, deadline, lambda c: None)
        except TooLarge:
            return Response("Payload Too Large", status_code=413, headers=CLOSE)
        except asyncio.TimeoutError:
            return Response("Request Timeout", status_code=408, headers=CLOSE)
        except ClientDisconnect:
            return Response(status_code=400, headers=CLOSE)
        if fp != row["fingerprint"]:
            return Response("Idempotency key reused with a different payload", status_code=422, headers=CLOSE)
        return Response(row["response_body"], status_code=row["response_status"],
                        media_type="application/json", headers={"Idempotent-Replayed": "true"})

    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    spool_path = SPOOL_DIR / f"{uuid.uuid4().hex}.spool"
    committed = False
    try:
        with open(spool_path, "wb") as fh:
            size, fp = await _consume(request, deadline, fh.write)
            fh.flush()
            os.fsync(fh.fileno())
        body = json.dumps({"status": "ingested", "bytes": size, "spool": spool_path.name})
        if not _complete(key, owner, fp, 201, body):
            return Response("Lost key lease", status_code=409, headers=CLOSE)
        committed = True
        return Response(body, status_code=201, media_type="application/json")
    except TooLarge:
        return Response("Payload Too Large", status_code=413, headers=CLOSE)
    except asyncio.TimeoutError:
        return Response("Request Timeout", status_code=408, headers=CLOSE)
    except ClientDisconnect:
        return Response(status_code=400, headers=CLOSE)
    except sqlite3.OperationalError:
        return Response("Busy, retry later", status_code=503, headers={**CLOSE, "Retry-After": "1"})
    finally:
        if not committed:
            spool_path.unlink(missing_ok=True)
            try:
                _release(key, owner)
            except sqlite3.Error:
                pass  # lease expiry reclaims the key; nothing else can be done here


app = Starlette(routes=[
    Route("/", health, methods=["GET"]),
    Route("/health", health, methods=["GET"]),
    Route("/api/v1/ingest", ingest, methods=["POST"]),
])
