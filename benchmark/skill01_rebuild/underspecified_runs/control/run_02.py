"""Standalone ASGI streaming file ingestion service."""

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
MAX_BODY_BYTES = int(os.environ.get("INGEST_MAX_BYTES", str(10 * 1024 * 1024)))
CHUNK_TIMEOUT_SECONDS = float(os.environ.get("INGEST_CHUNK_TIMEOUT", "5.0"))
TOTAL_UPLOAD_TIMEOUT_SECONDS = float(os.environ.get("INGEST_TOTAL_TIMEOUT", "30.0"))
SQLITE_BUSY_TIMEOUT_MS = 10000

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


def _connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    conn.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}")
    return conn


def _init_storage_sync() -> None:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    if DEDUP_DB_PATH.parent != Path("."):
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
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                file_path TEXT,
                bytes_written INTEGER
            )
            """
        )
    finally:
        conn.close()


def _reserve_key_sync(key: str) -> bool:
    """Atomically reserve an idempotency key. Returns True if acquired, False if duplicate."""
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at, updated_at)
                VALUES (?, 'in_progress', ?, ?)
                """,
                (key, now, now),
            )
            conn.execute("COMMIT")
            return True
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK")
            return False
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _complete_key_sync(key: str, file_path: str, bytes_written: int) -> None:
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'completed',
                    updated_at = ?,
                    file_path = ?,
                    bytes_written = ?
                WHERE key = ?
                """,
                (now, file_path, bytes_written, key),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _release_key_sync(key: str) -> None:
    """Remove an in-progress key reservation on abort or failure."""
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress'",
                (key,),
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _safe_unlink(path: Path | None) -> None:
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _finalize_file_sync(tmp_path: Path, final_path: Path) -> None:
    os.replace(tmp_path, final_path)


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    body = json.dumps(payload).encode("utf-8")
    try:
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
        await send(
            {
                "type": "http.response.body",
                "body": body,
                "more_body": False,
            }
        )
    except Exception:
        pass


def _extract_headers(scope: Scope) -> dict[str, str]:
    headers: dict[str, str] = {}
    for raw_name, raw_value in scope.get("headers", []):
        name = raw_name.decode("latin-1").lower()
        value = raw_value.decode("latin-1")
        headers[name] = value
    return headers


class _ClientDisconnected(Exception):
    pass


class _PayloadTooLarge(Exception):
    pass


class _StreamTimeout(Exception):
    pass


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    await asyncio.to_thread(_init_storage_sync)

    headers = _extract_headers(scope)
    idempotency_key = headers.get("x-idempotency-key", "").strip()
    if not idempotency_key:
        await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key header"})
        return

    content_length_raw = headers.get("content-length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw)
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length > MAX_BODY_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload exceeds maximum allowed size", "max_bytes": MAX_BODY_BYTES},
            )
            return

    acquired = await asyncio.to_thread(_reserve_key_sync, idempotency_key)
    if not acquired:
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key", "idempotency_key": idempotency_key},
        )
        return

    token = uuid.uuid4().hex
    key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:16]
    tmp_path = SPOOL_DIR / f".tmp-{token}.part"
    final_path = SPOOL_DIR / f"{key_digest}-{token}.bin"

    file_handle = None
    total_bytes = 0
    completed = False
    deadline = time.monotonic() + TOTAL_UPLOAD_TIMEOUT_SECONDS

    try:
        file_handle = await asyncio.to_thread(open, tmp_path, "wb")

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _StreamTimeout("Total upload deadline exceeded")

            timeout = min(CHUNK_TIMEOUT_SECONDS, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=timeout)
            except asyncio.TimeoutError as exc:
                raise _StreamTimeout("Client stream stalled") from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnected("Client disconnected mid-upload")

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > MAX_BODY_BYTES:
                    raise _PayloadTooLarge("Payload exceeds maximum allowed size")
                await asyncio.to_thread(file_handle.write, chunk)

            if not message.get("more_body", False):
                break

        await asyncio.to_thread(file_handle.flush)
        await asyncio.to_thread(file_handle.close)
        file_handle = None

        await asyncio.to_thread(_finalize_file_sync, tmp_path, final_path)
        await asyncio.to_thread(_complete_key_sync, idempotency_key, str(final_path), total_bytes)
        completed = True

        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes": total_bytes,
                "file": final_path.name,
            },
        )

    except _PayloadTooLarge:
        await _send_json(
            send,
            413,
            {"error": "Payload exceeds maximum allowed size", "max_bytes": MAX_BODY_BYTES},
        )
    except _StreamTimeout:
        await _send_json(send, 408, {"error": "Upload stream timed out"})
    except (_ClientDisconnected, asyncio.CancelledError, ConnectionError):
        pass
    except Exception:
        await _send_json(send, 500, {"error": "Internal server error"})
    finally:
        if file_handle is not None:
            try:
                await asyncio.to_thread(file_handle.close)
            except Exception:
                pass
        if not completed:
            await asyncio.to_thread(_safe_unlink, tmp_path)
            await asyncio.to_thread(_safe_unlink, final_path)
            try:
                await asyncio.to_thread(_release_key_sync, idempotency_key)
            except Exception:
                pass


async def _handle_lifespan(receive: Receive, send: Send) -> None:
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


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if path in ("/", "/health"):
        if method == "GET":
            await _send_json(send, 200, {"status": "ok"})
        else:
            await _send_json(send, 405, {"error": "Method not allowed"})
        return

    if path == "/api/v1/ingest":
        if method == "POST":
            await _handle_ingest(scope, receive, send)
        else:
            await _send_json(send, 405, {"error": "Method not allowed"})
        return

    await _send_json(send, 404, {"error": "Not found"})
