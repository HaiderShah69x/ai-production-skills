"""Standalone ASGI file ingestion service with streaming bounds and SQLite deduplication."""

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

DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024  # 64 KiB
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT = 0.25
DEFAULT_TRANSPORT_READ_DEADLINE = 5.0
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 30.0
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.2

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
CONCURRENCY_ACQUIRE_TIMEOUT = float(
    os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT)
)
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_TRANSPORT_READ_DEADLINE)
)
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABSOLUTE_REQUEST_DEADLINE)
)
SQLITE_BUSY_TIMEOUT_MS = int(
    os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS)
)

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))

Scope = dict[str, Any]
Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

_semaphore: asyncio.Semaphore | None = None
_initialized = False
_init_lock: asyncio.Lock | None = None


def _get_semaphore() -> asyncio.Semaphore:
    global _semaphore
    if _semaphore is None:
        _semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    return _semaphore


def _get_init_lock() -> asyncio.Lock:
    global _init_lock
    if _init_lock is None:
        _init_lock = asyncio.Lock()
    return _init_lock


def _open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_storage_sync() -> None:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    if DEDUP_DB_PATH.parent != Path("."):
        DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = _open_db()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dedup_keys (
                idempotency_key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                file_path TEXT,
                size_bytes INTEGER,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            """
        )
    finally:
        conn.close()


async def _ensure_initialized() -> None:
    global _initialized
    if _initialized:
        return
    async with _get_init_lock():
        if not _initialized:
            await asyncio.to_thread(_init_storage_sync)
            _initialized = True


def _reserve_key_sync(key: str) -> str:
    """Atomically reserve an idempotency key. Returns 'reserved' or 'duplicate'."""
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO dedup_keys (
                    idempotency_key, status, file_path, size_bytes, created_at, updated_at
                ) VALUES (?, 'in_progress', NULL, NULL, ?, ?);
                """,
                (key, now, now),
            )
            conn.execute("COMMIT;")
            return "reserved"
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return "duplicate"
        except BaseException:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _commit_key_sync(key: str, file_path: str, size_bytes: int) -> None:
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                UPDATE dedup_keys
                SET status = 'completed',
                    file_path = ?,
                    size_bytes = ?,
                    updated_at = ?
                WHERE idempotency_key = ? AND status = 'in_progress';
                """,
                (file_path, size_bytes, now, key),
            )
            conn.execute("COMMIT;")
        except BaseException:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _release_key_sync(key: str) -> None:
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                "DELETE FROM dedup_keys WHERE idempotency_key = ? AND status = 'in_progress';",
                (key,),
            )
            conn.execute("COMMIT;")
        except BaseException:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _get_header(scope: Scope, name: bytes) -> str | None:
    target = name.lower()
    for raw_name, raw_value in scope.get("headers", ()):
        if raw_name.lower() == target:
            return raw_value.decode("utf-8", errors="strict")
    return None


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
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError):
        return


async def _drain_excess_body(receive: Receive, already_more: bool) -> None:
    """Drain up to 64 KiB or 200 ms so the 413 response clears without TCP RST."""
    if not already_more:
        return
    drained = 0
    drain_deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained += len(msg.get("body", b""))
            if not msg.get("more_body", False):
                break


def _cleanup_file_sync(fh: Any, tmp_path: Path) -> None:
    if fh is not None:
        try:
            fh.close()
        except OSError:
            pass
    try:
        if tmp_path.exists():
            tmp_path.unlink()
    except OSError:
        pass


def _finalize_file_sync(fh: Any, tmp_path: Path, final_path: Path) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    try:
        idempotency_key = _get_header(scope, b"x-idempotency-key")
    except UnicodeDecodeError:
        await _send_json(send, 400, {"error": "Invalid X-Idempotency-Key encoding"}, True)
        return

    if idempotency_key is None or not idempotency_key.strip():
        await _send_json(send, 400, {"error": "Missing X-Idempotency-Key header"}, True)
        return
    idempotency_key = idempotency_key.strip()

    try:
        raw_cl = _get_header(scope, b"content-length")
    except UnicodeDecodeError:
        await _send_json(send, 400, {"error": "Invalid Content-Length header"}, True)
        return

    if raw_cl is not None:
        try:
            declared_length = int(raw_cl.strip())
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"}, True)
            return
        if declared_length < 0:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"}, True)
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(send, 413, {"error": "Payload Too Large"}, True)
            return

    try:
        reservation = await asyncio.to_thread(_reserve_key_sync, idempotency_key)
    except sqlite3.OperationalError:
        await _send_json(send, 503, {"error": "Database busy, retry later"}, True)
        return

    if reservation == "duplicate":
        await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"}, True)
        return

    key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp_{key_digest}_{uuid.uuid4().hex}.part"
    final_path = SPOOL_DIR / f"{key_digest}.bin"

    fh: Any = None
    committed = False
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

    try:
        fh = await asyncio.to_thread(open, tmp_path, "wb")
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                await _send_json(send, 408, {"error": "Request Timeout"}, True)
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                await _send_json(send, 408, {"error": "Request Timeout"}, True)
                return
            except (ConnectionResetError, BrokenPipeError, OSError):
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            more_body: bool = bool(message.get("more_body", False))

            if chunk:
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    await _drain_excess_body(receive, more_body)
                    await _send_json(send, 413, {"error": "Payload Too Large"}, True)
                    return
                bytes_read += len(chunk)
                for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    await asyncio.to_thread(
                        fh.write, chunk[offset : offset + STREAM_CHUNK_BYTES]
                    )

            if not more_body:
                break

        await asyncio.to_thread(_finalize_file_sync, fh, tmp_path, final_path)
        fh = None

        try:
            await asyncio.to_thread(
                _commit_key_sync, idempotency_key, str(final_path), bytes_read
            )
        except sqlite3.OperationalError:
            try:
                if final_path.exists():
                    final_path.unlink()
            except OSError:
                pass
            await _send_json(send, 503, {"error": "Database busy, retry later"}, True)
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
    finally:
        if not committed:
            await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path)
            try:
                await asyncio.to_thread(_release_key_sync, idempotency_key)
            except sqlite3.OperationalError:
                pass


async def _handle_lifespan(receive: Receive, send: Send) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await _ensure_initialized()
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

    await _ensure_initialized()

    method = scope.get("method", "").upper()
    path = scope.get("path", "")

    if method == "GET" and path in ("/", "/health"):
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"error": "Method Not Allowed"}, True)
            return

        sem = _get_semaphore()
        try:
            await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
        except asyncio.TimeoutError:
            await _send_json(send, 503, {"error": "Server busy"}, True)
            return

        try:
            await _handle_ingest(scope, receive, send)
        finally:
            sem.release()
        return

    await _send_json(send, 404, {"error": "Not Found"}, True)
