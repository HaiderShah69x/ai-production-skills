"""Standalone ASGI streaming ingest service with multi-worker SQLite deduplication."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Awaitable, Callable

SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")
MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "30.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "128"))

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.2

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]

_init_lock = threading.Lock()
_initialized = False
_concurrency_sem: asyncio.Semaphore | None = None


class _ClientDisconnect(Exception):
    """Raised when the client disconnects mid-stream."""


def _get_semaphore() -> asyncio.Semaphore:
    global _concurrency_sem
    if _concurrency_sem is None:
        _concurrency_sem = asyncio.Semaphore(MAX_CONCURRENCY)
    return _concurrency_sem


def _open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DEDUP_DB_PATH, timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def _ensure_initialized() -> None:
    global _initialized
    if _initialized:
        return
    with _init_lock:
        if _initialized:
            return
        os.makedirs(SPOOL_DIR, exist_ok=True)
        db_dir = os.path.dirname(DEDUP_DB_PATH)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        conn = _open_db()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    completed_at REAL,
                    spool_path TEXT,
                    size_bytes INTEGER
                );
                """
            )
        finally:
            conn.close()
        _initialized = True


def _reserve_key(key: str) -> str:
    """Atomically reserve an idempotency key. Returns 'reserved', 'duplicate', or 'busy'."""
    _ensure_initialized()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                "INSERT INTO idempotency_keys (key, status, created_at) VALUES (?, 'in_progress', ?)",
                (key, time.time()),
            )
            conn.execute("COMMIT;")
            return "reserved"
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return "duplicate"
    except sqlite3.OperationalError:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        return "busy"
    finally:
        conn.close()


def _complete_key(key: str, spool_path: str, size_bytes: int) -> None:
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed', completed_at = ?, spool_path = ?, size_bytes = ?
            WHERE key = ? AND status = 'in_progress'
            """,
            (time.time(), spool_path, size_bytes, key),
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()


def _release_key(key: str) -> None:
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress'",
            (key,),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
    finally:
        conn.close()


def _safe_remove(path: str | None) -> None:
    if path is None:
        return
    try:
        os.unlink(path)
    except OSError:
        pass


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(scope: Scope, name: bytes) -> str | None:
    target = name.lower()
    for k, v in scope.get("headers", []):
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _drain_stream(receive: Receive) -> None:
    """Drain bounded unread bytes before sending an early 413 response."""
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except asyncio.TimeoutError:
            break
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained += len(msg.get("body", b""))
            if not msg.get("more_body", False):
                break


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
            content_length = int(content_length_raw)
        except ValueError:
            await _send_json(
                send, 400, {"error": "Invalid Content-Length header"}, close_connection=True
            )
            return
        if content_length < 0:
            await _send_json(
                send, 400, {"error": "Negative Content-Length header"}, close_connection=True
            )
            return
        if content_length > MAX_INGRESS_BYTES:
            await _send_json(
                send, 413, {"error": "Payload Too Large"}, close_connection=True
            )
            return

    reservation = await asyncio.to_thread(_reserve_key, idempotency_key)
    if reservation == "duplicate":
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key", "key": idempotency_key},
            close_connection=True,
        )
        return
    if reservation == "busy":
        await _send_json(
            send,
            503,
            {"error": "Service temporarily busy"},
            close_connection=True,
        )
        return

    key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    tmp_path = os.path.join(SPOOL_DIR, f".tmp_{key_digest}_{uuid.uuid4().hex}")
    final_path = os.path.join(SPOOL_DIR, f"{key_digest}.bin")

    fh = None
    completed = False
    moved = False
    bytes_read = 0
    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

    try:
        fh = await asyncio.to_thread(open, tmp_path, "wb")
        while True:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("Absolute request deadline exceeded")
            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            msg = await asyncio.wait_for(receive(), timeout=read_timeout)
            msg_type = msg.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnect()
            if msg_type != "http.request":
                continue

            chunk = msg.get("body", b"")
            more_body = bool(msg.get("more_body", False))

            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    await asyncio.to_thread(fh.close)
                    fh = None
                    await asyncio.to_thread(_safe_remove, tmp_path)
                    await asyncio.to_thread(_release_key, idempotency_key)
                    if more_body:
                        await _drain_stream(receive)
                    await _send_json(
                        send, 413, {"error": "Payload Too Large"}, close_connection=True
                    )
                    completed = True  # Already cleaned up and responded
                    return
                await asyncio.to_thread(fh.write, chunk)

            if not more_body:
                break

        await asyncio.to_thread(fh.flush)
        await asyncio.to_thread(fh.close)
        fh = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        moved = True

        await asyncio.to_thread(_complete_key, idempotency_key, final_path, bytes_read)
        completed = True

        await _send_json(
            send,
            200,
            {"status": "ingested", "key": idempotency_key, "bytes": bytes_read},
        )
    except _ClientDisconnect:
        return
    except asyncio.TimeoutError:
        try:
            await _send_json(
                send, 408, {"error": "Request Timeout"}, close_connection=True
            )
        except Exception:
            pass
    except Exception:
        try:
            await _send_json(
                send, 500, {"error": "Internal Server Error"}, close_connection=True
            )
        except Exception:
            pass
    finally:
        if fh is not None:
            try:
                await asyncio.to_thread(fh.close)
            except Exception:
                pass
        if not completed:
            await asyncio.to_thread(_safe_remove, tmp_path)
            if moved:
                await asyncio.to_thread(_safe_remove, final_path)
            await asyncio.to_thread(_release_key, idempotency_key)


async def _handle_lifespan(receive: Receive, send: Send) -> None:
    while True:
        msg = await receive()
        msg_type = msg.get("type")
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(_ensure_initialized)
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

    if method == "POST" and path == "/api/v1/ingest":
        sem = _get_semaphore()
        try:
            await asyncio.wait_for(sem.acquire(), timeout=0.05)
        except asyncio.TimeoutError:
            await _send_json(
                send, 503, {"error": "Server overloaded"}, close_connection=True
            )
            return
        try:
            await _handle_ingest(scope, receive, send)
        finally:
            sem.release()
        return

    await _send_json(send, 404, {"error": "Not Found"})
