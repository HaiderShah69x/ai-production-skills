"""Standalone ASGI streaming ingest application with multi-worker deduplication."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(64 * 1024)))

MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "64"))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", "0.1"))

TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "30.0"))

SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", "5000"))

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.200

# ---------------------------------------------------------------------------
# Process-local concurrency & thread-local SQLite state
# ---------------------------------------------------------------------------

_CONCURRENCY_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENCY)
_THREAD_LOCAL = threading.local()
_DB_INIT_LOCK = threading.Lock()
_DB_INITIALIZED = False

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


def _get_db_connection() -> sqlite3.Connection:
    conn: sqlite3.Connection | None = getattr(_THREAD_LOCAL, "conn", None)
    db_path_str = str(DB_PATH)
    if conn is not None and getattr(_THREAD_LOCAL, "db_path", None) == db_path_str:
        return conn

    if conn is not None:
        try:
            conn.close()
        except sqlite3.Error:
            pass

    conn = sqlite3.connect(db_path_str, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0, isolation_level=None)
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    _THREAD_LOCAL.conn = conn
    _THREAD_LOCAL.db_path = db_path_str
    return conn


def _ensure_storage_initialized() -> None:
    global _DB_INITIALIZED
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    if _DB_INITIALIZED and DB_PATH.exists():
        return

    with _DB_INIT_LOCK:
        SPOOL_DIR.mkdir(parents=True, exist_ok=True)
        last_err: Exception | None = None
        for attempt in range(5):
            try:
                conn = _get_db_connection()
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        key TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        completed_at REAL,
                        file_path TEXT,
                        bytes_written INTEGER
                    );
                    """
                )
                _DB_INITIALIZED = True
                return
            except sqlite3.OperationalError as exc:
                last_err = exc
                time.sleep(0.05 * (attempt + 1))
        if last_err is not None:
            raise last_err


def _reserve_idempotency_key(key: str) -> tuple[bool, str | None]:
    """Atomically reserve an idempotency key.

    Returns (acquired, existing_status).
    """
    _ensure_storage_initialized()
    conn = _get_db_connection()
    now = time.time()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        cursor = conn.execute(
            """
            INSERT INTO idempotency_keys (key, status, created_at)
            VALUES (?, 'in_progress', ?)
            ON CONFLICT(key) DO NOTHING;
            """,
            (key, now),
        )
        if cursor.rowcount == 1:
            conn.execute("COMMIT;")
            return True, None

        row = conn.execute(
            "SELECT status FROM idempotency_keys WHERE key = ?;",
            (key,),
        ).fetchone()
        conn.execute("COMMIT;")
        return False, (row[0] if row else "unknown")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise


def _complete_idempotency_key(key: str, file_path: str, bytes_written: int) -> bool:
    conn = _get_db_connection()
    now = time.time()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        cursor = conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed',
                completed_at = ?,
                file_path = ?,
                bytes_written = ?
            WHERE key = ? AND status = 'in_progress';
            """,
            (now, file_path, bytes_written, key),
        )
        conn.execute("COMMIT;")
        return cursor.rowcount == 1
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise


def _release_idempotency_key(key: str) -> None:
    conn = _get_db_connection()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
            (key,),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass


def _write_chunk(file_obj: Any, data: bytes) -> None:
    file_obj.write(data)


def _finalize_spool_file(tmp_path: Path, final_path: Path) -> None:
    os.replace(tmp_path, final_path)


def _remove_file_quietly(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


# ---------------------------------------------------------------------------
# ASGI helpers
# ---------------------------------------------------------------------------


def _get_header(scope: Scope, name: bytes) -> str | None:
    target = name.lower()
    for header_name, header_value in scope.get("headers", ()):
        if header_name.lower() == target:
            return header_value.decode("latin-1")
    return None


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    *,
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": headers,
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": body,
            "more_body": False,
        }
    )


async def _drain_excess_stream(receive: Receive) -> None:
    """Drain up to 64 KiB or 200 ms after an early 413 decision."""
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            message = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type != "http.request":
            break
        drained += len(message.get("body", b""))
        if not message.get("more_body", False):
            break


async def _acquire_concurrency_slot() -> bool:
    try:
        await asyncio.wait_for(
            _CONCURRENCY_SEMAPHORE.acquire(),
            timeout=CONCURRENCY_ACQUIRE_TIMEOUT,
        )
        return True
    except asyncio.TimeoutError:
        return False


# ---------------------------------------------------------------------------
# Endpoint handlers
# ---------------------------------------------------------------------------


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    idempotency_key = _get_header(scope, b"x-idempotency-key")
    if not idempotency_key or not idempotency_key.strip():
        await _send_json(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
            close_connection=True,
        )
        return

    content_length_raw = _get_header(scope, b"content-length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw.strip())
            if content_length < 0:
                raise ValueError("negative content-length")
        except ValueError:
            await _send_json(
                send,
                400,
                {"error": "Invalid Content-Length header"},
                close_connection=True,
            )
            return
        if content_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
                close_connection=True,
            )
            return

    try:
        acquired, _existing_status = await asyncio.to_thread(
            _reserve_idempotency_key,
            idempotency_key,
        )
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"error": "Service temporarily unavailable due to database contention"},
            close_connection=True,
        )
        return

    if not acquired:
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key"},
            close_connection=True,
        )
        return

    key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp_{key_digest}_{uuid.uuid4().hex}"
    final_path = SPOOL_DIR / f"{key_digest}.bin"

    bytes_read = 0
    committed = False
    file_obj: Any = None

    try:
        file_obj = await asyncio.to_thread(open, tmp_path, "wb")
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        more_body = True

        while more_body:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0.0:
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                return
            except (ConnectionResetError, BrokenPipeError, OSError):
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return
            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    await _drain_excess_stream(receive)
                    await _send_json(
                        send,
                        413,
                        {"error": "Payload Too Large"},
                        close_connection=True,
                    )
                    return

                bytes_read += len(chunk)
                # Write in bounded slices if a server delivers a large single frame.
                for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    await asyncio.to_thread(
                        _write_chunk,
                        file_obj,
                        chunk[offset : offset + STREAM_CHUNK_BYTES],
                    )

            more_body = bool(message.get("more_body", False))

        await asyncio.to_thread(file_obj.flush)
        await asyncio.to_thread(file_obj.close)
        file_obj = None

        await asyncio.to_thread(_finalize_spool_file, tmp_path, final_path)
        updated = await asyncio.to_thread(
            _complete_idempotency_key,
            idempotency_key,
            str(final_path),
            bytes_read,
        )
        if not updated:
            await asyncio.to_thread(_remove_file_quietly, final_path)
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            return

        committed = True
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes_written": bytes_read,
                "file": final_path.name,
            },
        )
    except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
        return
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"error": "Service temporarily unavailable"},
            close_connection=True,
        )
    finally:
        if file_obj is not None:
            try:
                await asyncio.to_thread(file_obj.close)
            except OSError:
                pass
        if not committed:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_release_idempotency_key, idempotency_key)


async def _handle_lifespan(receive: Receive, send: Send) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(_ensure_storage_initialized)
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

    method = scope.get("method", "").upper()
    path = scope.get("path", "")

    if method == "GET" and path in ("/", "/health"):
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(
                send,
                405,
                {"error": "Method Not Allowed"},
                close_connection=True,
            )
            return

        if not await _acquire_concurrency_slot():
            await _send_json(
                send,
                503,
                {"error": "Server busy"},
                close_connection=True,
            )
            return

        try:
            await _handle_ingest(scope, receive, send)
        finally:
            _CONCURRENCY_SEMAPHORE.release()
        return

    await _send_json(send, 404, {"error": "Not Found"})
