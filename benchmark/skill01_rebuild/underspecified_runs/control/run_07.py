"""Standalone ASGI streaming ingest service with SQLite deduplication and resource bounds."""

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

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))  # 10 MiB
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(64 * 1024)))  # 64 KiB
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "30.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "64"))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", "0.1"))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", "5000"))

EARLY_REJECT_DRAIN_BYTES = 64 * 1024
EARLY_REJECT_DRAIN_SECONDS = 0.2

_SEMAPHORE: asyncio.Semaphore | None = None
_DB_INITIALIZED = False

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


def _get_semaphore() -> asyncio.Semaphore:
    global _SEMAPHORE
    if _SEMAPHORE is None:
        _SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENCY)
    return _SEMAPHORE


def _open_db() -> sqlite3.Connection:
    DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    return conn


def _init_db_sync() -> None:
    global _DB_INITIALIZED
    if _DB_INITIALIZED:
        return
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    last_err: Exception | None = None
    for attempt in range(5):
        conn: sqlite3.Connection | None = None
        try:
            conn = _open_db()
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    spool_path TEXT,
                    size_bytes INTEGER,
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


def _reserve_key_sync(key: str) -> bool:
    _init_db_sync()
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            INSERT INTO idempotency_keys (key, status, created_at, updated_at)
            VALUES (?, 'in_progress', ?, ?)
            ON CONFLICT(key) DO NOTHING;
            """,
            (key, now, now),
        )
        reserved = cur.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _commit_key_sync(key: str, spool_path: str, size_bytes: int) -> None:
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed',
                spool_path = ?,
                size_bytes = ?,
                updated_at = ?
            WHERE key = ? AND status = 'in_progress';
            """,
            (spool_path, size_bytes, now, key),
        )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _release_key_sync(key: str) -> None:
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
            (key,),
        )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _write_chunk_sync(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        written += os.write(fd, view[written:])


def _finalize_file_sync(fd: int, tmp_path: Path, final_path: Path) -> None:
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, final_path)


def _cleanup_temp_file_sync(fd: int | None, tmp_path: Path | None) -> None:
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            pass
    if tmp_path is not None:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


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
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


async def _drain_excess_stream(receive: Receive) -> None:
    """Drain limited incoming chunks after 413 to avoid abrupt TCP RST without enabling DoS."""
    drained = 0
    drain_deadline = time.monotonic() + EARLY_REJECT_DRAIN_SECONDS
    while drained < EARLY_REJECT_DRAIN_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            message = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, OSError):
            break
        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type != "http.request":
            continue
        drained += len(message.get("body", b""))
        if not message.get("more_body", False):
            break


def _get_header(scope: Scope, name: bytes) -> str | None:
    target = name.lower()
    for header_name, header_value in scope.get("headers", ()):
        if header_name.lower() == target:
            return header_value.decode("latin-1")
    return None


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    idempotency_key = _get_header(scope, b"x-idempotency-key")
    if idempotency_key is None or not idempotency_key.strip():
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

    semaphore = _get_semaphore()
    try:
        await asyncio.wait_for(semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
    except asyncio.TimeoutError:
        await _send_json(
            send,
            503,
            {"error": "Server busy, try again later"},
            close_connection=True,
        )
        return

    reserved = False
    committed = False
    fd: int | None = None
    tmp_path: Path | None = None

    try:
        try:
            reserved = await asyncio.to_thread(_reserve_key_sync, idempotency_key)
        except sqlite3.OperationalError:
            await _send_json(
                send,
                503,
                {"error": "Database busy, try again later"},
                close_connection=True,
            )
            return

        if not reserved:
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            return

        SPOOL_DIR.mkdir(parents=True, exist_ok=True)
        key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        tmp_path = SPOOL_DIR / f".{key_digest}.{uuid.uuid4().hex}.part"
        final_path = SPOOL_DIR / f"{key_digest}.bin"
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)

        bytes_read = 0
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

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

            chunk: bytes = message.get("body", b"")
            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    await asyncio.to_thread(_cleanup_temp_file_sync, fd, tmp_path)
                    fd = None
                    tmp_path = None
                    await _drain_excess_stream(receive)
                    await _send_json(
                        send,
                        413,
                        {"error": "Payload Too Large"},
                        close_connection=True,
                    )
                    return

                for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    await asyncio.to_thread(
                        _write_chunk_sync,
                        fd,
                        chunk[offset : offset + STREAM_CHUNK_BYTES],
                    )

            if not message.get("more_body", False):
                break

        await asyncio.to_thread(_finalize_file_sync, fd, tmp_path, final_path)
        fd = None
        tmp_path = None

        await asyncio.to_thread(
            _commit_key_sync,
            idempotency_key,
            str(final_path),
            bytes_read,
        )
        committed = True

        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "key": idempotency_key,
                "bytes": bytes_read,
                "path": str(final_path),
            },
        )
    except (ConnectionResetError, BrokenPipeError, OSError):
        return
    finally:
        if not committed:
            await asyncio.to_thread(_cleanup_temp_file_sync, fd, tmp_path)
            if reserved:
                try:
                    await asyncio.to_thread(_release_key_sync, idempotency_key)
                except sqlite3.Error:
                    pass
        semaphore.release()


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """ASGI application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(_init_db_sync)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if path in ("/", "/health"):
        if method != "GET":
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not Found"})
