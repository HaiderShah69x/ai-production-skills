"""Standalone ASGI streaming file ingestion service with multi-worker SQLite deduplication."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

SPOOL_DIR = Path(os.environ.get("INGEST_SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.environ.get("INGEST_DEDUP_DB", "./dedup.db"))

MAX_PAYLOAD_BYTES = int(os.environ.get("INGEST_MAX_BYTES", str(10 * 1024 * 1024)))  # 10 MiB
CHUNK_TIMEOUT_SECONDS = float(os.environ.get("INGEST_CHUNK_TIMEOUT", "5.0"))
TOTAL_TIMEOUT_SECONDS = float(os.environ.get("INGEST_TOTAL_TIMEOUT", "30.0"))
DB_BUSY_TIMEOUT_MS = 5000

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]
ASGIScope = dict[str, Any]

_db_initialized = False


def _connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=DB_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    conn.execute(f"PRAGMA busy_timeout = {DB_BUSY_TIMEOUT_MS}")
    return conn


def _init_storage_sync() -> None:
    global _db_initialized
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect_db()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                claim_token TEXT NOT NULL,
                file_path TEXT,
                size_bytes INTEGER,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        _db_initialized = True
    finally:
        conn.close()


async def _ensure_initialized() -> None:
    if not _db_initialized:
        await asyncio.to_thread(_init_storage_sync)


def _claim_key_sync(key: str, claim_token: str) -> bool:
    """Atomically claim an idempotency key. Returns True if claimed, False if duplicate."""
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, claim_token, created_at, updated_at)
                VALUES (?, 'in_progress', ?, ?, ?)
                """,
                (key, claim_token, now, now),
            )
            conn.execute("COMMIT")
            return True
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK")
            return False
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _complete_key_sync(key: str, claim_token: str, file_path: str, size_bytes: int) -> None:
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed', file_path = ?, size_bytes = ?, updated_at = ?
            WHERE key = ? AND claim_token = ? AND status = 'in_progress'
            """,
            (file_path, size_bytes, now, key, claim_token),
        )
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _release_key_sync(key: str, claim_token: str) -> None:
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            DELETE FROM idempotency_keys
            WHERE key = ? AND claim_token = ? AND status = 'in_progress'
            """,
            (key, claim_token),
        )
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
    finally:
        conn.close()


def _unlink_quietly(path: Path | None) -> None:
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


async def _send_json(send: ASGISend, status: int, payload: dict[str, Any]) -> None:
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _handle_ingest(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
    await _ensure_initialized()
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    raw_key = _get_header(headers, b"x-idempotency-key")
    if raw_key is None or not raw_key.strip():
        await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key header"})
        return
    idempotency_key = raw_key.strip()

    content_length_str = _get_header(headers, b"content-length")
    if content_length_str is not None:
        try:
            content_length = int(content_length_str)
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"error": "Negative Content-Length header"})
            return
        if content_length > MAX_PAYLOAD_BYTES:
            await _send_json(send, 413, {"error": "Payload too large"})
            return

    claim_token = uuid.uuid4().hex
    claimed = await asyncio.to_thread(_claim_key_sync, idempotency_key, claim_token)
    if not claimed:
        await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
        return

    safe_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp-{safe_digest}-{claim_token}"
    final_path = SPOOL_DIR / f"{safe_digest}.bin"

    completed = False
    total_bytes = 0
    file_obj = None
    deadline = time.monotonic() + TOTAL_TIMEOUT_SECONDS

    try:
        file_obj = await asyncio.to_thread(open, tmp_path, "wb")

        while True:
            remaining_total = deadline - time.monotonic()
            if remaining_total <= 0:
                raise TimeoutError("Total upload timeout exceeded")

            step_timeout = min(CHUNK_TIMEOUT_SECONDS, remaining_total)
            message = await asyncio.wait_for(receive(), timeout=step_timeout)
            msg_type = message.get("type")

            if msg_type == "http.disconnect":
                raise ConnectionResetError("Client disconnected mid-upload")

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > MAX_PAYLOAD_BYTES:
                    await asyncio.to_thread(file_obj.close)
                    file_obj = None
                    _unlink_quietly(tmp_path)
                    await asyncio.to_thread(_release_key_sync, idempotency_key, claim_token)
                    await _send_json(send, 413, {"error": "Payload too large"})
                    return
                await asyncio.to_thread(file_obj.write, chunk)

            if not message.get("more_body", False):
                break

        await asyncio.to_thread(file_obj.flush)
        await asyncio.to_thread(os.fsync, file_obj.fileno())
        await asyncio.to_thread(file_obj.close)
        file_obj = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        await asyncio.to_thread(
            _complete_key_sync,
            idempotency_key,
            claim_token,
            str(final_path),
            total_bytes,
        )
        completed = True

        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "key": idempotency_key,
                "bytes": total_bytes,
                "file": final_path.name,
            },
        )
    except (asyncio.TimeoutError, TimeoutError):
        if file_obj is not None:
            await asyncio.to_thread(file_obj.close)
            file_obj = None
        _unlink_quietly(tmp_path)
        await asyncio.to_thread(_release_key_sync, idempotency_key, claim_token)
        await _send_json(send, 408, {"error": "Request stream timed out"})
    except ConnectionResetError:
        if file_obj is not None:
            await asyncio.to_thread(file_obj.close)
            file_obj = None
        _unlink_quietly(tmp_path)
        await asyncio.to_thread(_release_key_sync, idempotency_key, claim_token)
    except asyncio.CancelledError:
        if file_obj is not None:
            try:
                file_obj.close()
            except OSError:
                pass
            file_obj = None
        if not completed:
            _unlink_quietly(tmp_path)
            try:
                _release_key_sync(idempotency_key, claim_token)
            except Exception:
                pass
        raise
    except Exception:
        if file_obj is not None:
            await asyncio.to_thread(file_obj.close)
            file_obj = None
        if not completed:
            _unlink_quietly(tmp_path)
            await asyncio.to_thread(_release_key_sync, idempotency_key, claim_token)
        await _send_json(send, 500, {"error": "Internal server error"})


async def _handle_lifespan(receive: ASGIReceive, send: ASGISend) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(_init_storage_sync)
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return


async def app(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
    """Top-level ASGI 3.0 application."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if method == "GET" and path in ("/", "/health"):
        await _ensure_initialized()
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"error": "Method not allowed"})
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not found"})
