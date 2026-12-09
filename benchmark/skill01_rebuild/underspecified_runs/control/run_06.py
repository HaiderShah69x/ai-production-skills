"""Standalone ASGI streaming file ingestion service with multi-worker deduplication."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import time
import uuid
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(64 * 1024)))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "30.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "64"))
ACQUIRE_TIMEOUT = float(os.getenv("ACQUIRE_TIMEOUT", "0.25"))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", "5000"))

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.2

_SEMAPHORE: Optional[asyncio.Semaphore] = None
_DB_INITIALIZED = False


def _get_semaphore() -> asyncio.Semaphore:
    global _SEMAPHORE
    if _SEMAPHORE is None:
        _SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENCY)
    return _SEMAPHORE


def _connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        DEDUP_DB_PATH,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    return conn


def _init_storage_sync() -> None:
    global _DB_INITIALIZED
    os.makedirs(SPOOL_DIR, exist_ok=True)
    last_err: Optional[Exception] = None
    for attempt in range(5):
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = _connect_db()
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    spool_path TEXT,
                    bytes_written INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                """
            )
            _DB_INITIALIZED = True
            return
        except sqlite3.OperationalError as exc:
            last_err = exc
            time.sleep(0.05 * (attempt + 1))
        finally:
            if conn is not None:
                conn.close()
    if last_err is not None:
        raise last_err


async def _ensure_initialized() -> None:
    if not _DB_INITIALIZED:
        await asyncio.to_thread(_init_storage_sync)


def _reserve_key_sync(key: str) -> str:
    """Atomically reserve an idempotency key. Returns 'acquired' or 'duplicate'."""
    conn = _connect_db()
    try:
        now = time.time()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at, updated_at)
                VALUES (?, 'in_progress', ?, ?);
                """,
                (key, now, now),
            )
            conn.execute("COMMIT;")
            return "acquired"
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return "duplicate"
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _complete_key_sync(key: str, spool_path: str, bytes_written: int) -> bool:
    """Mark an in-progress idempotency key as completed."""
    conn = _connect_db()
    try:
        now = time.time()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'completed',
                    spool_path = ?,
                    bytes_written = ?,
                    updated_at = ?
                WHERE key = ? AND status = 'in_progress';
                """,
                (spool_path, bytes_written, now, key),
            )
            conn.execute("COMMIT;")
            return cur.rowcount == 1
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _release_key_sync(key: str) -> None:
    """Delete an uncommitted in-progress idempotency key on abort/failure."""
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
                (key,),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _parse_headers(raw_headers: Iterable[Tuple[bytes, bytes]]) -> Dict[bytes, bytes]:
    headers: Dict[bytes, bytes] = {}
    for name, value in raw_headers:
        headers[name.lower()] = value
    return headers


async def _send_json(
    send: Callable[[Dict[str, Any]], Any],
    status: int,
    payload: Dict[str, Any],
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


async def _drain_bounded(receive: Callable[[], Any]) -> None:
    """Drain remaining incoming chunks under a strict 64 KiB / 200 ms cap."""
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, Exception):
            break
        if msg.get("type") == "http.disconnect":
            break
        drained += len(msg.get("body", b""))
        if not msg.get("more_body", False):
            break


def _safe_unlink(path: Optional[str]) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


def _write_chunk_sync(fh: Any, data: bytes) -> None:
    fh.write(data)


def _finalize_file_sync(fh: Any, tmp_path: str, final_path: str) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


async def _handle_ingest(
    scope: Dict[str, Any],
    receive: Callable[[], Any],
    send: Callable[[Dict[str, Any]], Any],
) -> None:
    headers = _parse_headers(scope.get("headers", []))

    raw_key = headers.get(b"x-idempotency-key")
    if raw_key is None:
        await _send_json(send, 400, {"error": "Missing X-Idempotency-Key header"})
        return
    try:
        idempotency_key = raw_key.decode("utf-8").strip()
    except UnicodeDecodeError:
        await _send_json(send, 400, {"error": "Invalid X-Idempotency-Key encoding"})
        return
    if not idempotency_key:
        await _send_json(send, 400, {"error": "Empty X-Idempotency-Key header"})
        return

    raw_content_length = headers.get(b"content-length")
    if raw_content_length is not None:
        try:
            declared_length = int(raw_content_length.decode("ascii").strip())
        except (ValueError, UnicodeDecodeError):
            await _send_json(send, 400, {"error": "Invalid Content-Length header"}, close_connection=True)
            return
        if declared_length < 0:
            await _send_json(send, 400, {"error": "Negative Content-Length header"}, close_connection=True)
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                close_connection=True,
            )
            return

    sem = _get_semaphore()
    acquired_sem = False
    try:
        try:
            await asyncio.wait_for(sem.acquire(), timeout=ACQUIRE_TIMEOUT)
            acquired_sem = True
        except asyncio.TimeoutError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable"},
                close_connection=True,
            )
            return

        await _ensure_initialized()

        try:
            reservation = await asyncio.to_thread(_reserve_key_sync, idempotency_key)
        except sqlite3.OperationalError:
            await _send_json(
                send,
                503,
                {"error": "Datastore temporarily busy"},
                close_connection=True,
            )
            return

        if reservation != "acquired":
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
            )
            return

        key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        tmp_path = os.path.join(SPOOL_DIR, f".tmp_{key_digest}_{uuid.uuid4().hex}")
        final_path = os.path.join(SPOOL_DIR, f"{key_digest}.bin")

        fh: Optional[Any] = None
        committed = False
        bytes_read = 0
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

        try:
            fh = await asyncio.to_thread(open, tmp_path, "wb")

            while True:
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

                msg_type = message.get("type")
                if msg_type == "http.disconnect":
                    return

                if msg_type != "http.request":
                    continue

                chunk = message.get("body", b"")
                more_body = bool(message.get("more_body", False))

                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    if more_body:
                        await _drain_bounded(receive)
                    await _send_json(
                        send,
                        413,
                        {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                        close_connection=True,
                    )
                    return

                if chunk:
                    bytes_read += len(chunk)
                    for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                        slice_bytes = chunk[offset : offset + STREAM_CHUNK_BYTES]
                        await asyncio.to_thread(_write_chunk_sync, fh, slice_bytes)

                if not more_body:
                    break

            await asyncio.to_thread(_finalize_file_sync, fh, tmp_path, final_path)
            fh = None

            try:
                updated = await asyncio.to_thread(_complete_key_sync, idempotency_key, final_path, bytes_read)
            except sqlite3.OperationalError:
                _safe_unlink(final_path)
                await _send_json(
                    send,
                    503,
                    {"error": "Datastore temporarily busy"},
                    close_connection=True,
                )
                return

            if not updated:
                _safe_unlink(final_path)
                await _send_json(
                    send,
                    409,
                    {"error": "Duplicate X-Idempotency-Key"},
                )
                return

            committed = True
            await _send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idempotency_key,
                    "bytes": bytes_read,
                },
            )
        except (ConnectionResetError, BrokenPipeError, OSError):
            return
        finally:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
            if not committed:
                _safe_unlink(tmp_path)
                try:
                    await asyncio.to_thread(_release_key_sync, idempotency_key)
                except sqlite3.Error:
                    pass
    finally:
        if acquired_sem:
            sem.release()


async def _handle_lifespan(
    receive: Callable[[], Any],
    send: Callable[[Dict[str, Any]], Any],
) -> None:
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


async def app(
    scope: Dict[str, Any],
    receive: Callable[[], Any],
    send: Callable[[Dict[str, Any]], Any],
) -> None:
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
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not Found"})
