"""Standalone ASGI streaming ingest service with multi-worker deduplication and resource bounds."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Coroutine

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger("streaming_ingest")
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(handler)
logger.setLevel(logging.INFO)

DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS))

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))
IPC_LOCK_DIR = Path(os.getenv("IPC_LOCK_DIR", "./.ipc_slots"))

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.200

_STORAGE_INITIALIZED = False
_LOCAL_SEMAPHORE: asyncio.Semaphore | None = None
_SEMAPHORE_LOOP: asyncio.AbstractEventLoop | None = None

Receive = Callable[[], Coroutine[Any, Any, dict[str, Any]]]
Send = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


class _ClientDisconnectError(Exception):
    """Raised when the client disconnects mid-stream."""


class _RequestTimeoutError(Exception):
    """Raised when a per-read or absolute request deadline expires."""


class _PayloadTooLargeError(Exception):
    """Raised when the streamed body exceeds MAX_INGRESS_BYTES."""


def _get_local_semaphore() -> asyncio.Semaphore:
    global _LOCAL_SEMAPHORE, _SEMAPHORE_LOOP
    loop = asyncio.get_running_loop()
    if _LOCAL_SEMAPHORE is None or _SEMAPHORE_LOOP is not loop:
        _LOCAL_SEMAPHORE = asyncio.Semaphore(max(1, MAX_CONCURRENCY))
        _SEMAPHORE_LOOP = loop
    return _LOCAL_SEMAPHORE


def _init_storage_sync() -> None:
    global _STORAGE_INITIALIZED
    if _STORAGE_INITIALIZED:
        return
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    IPC_LOCK_DIR.mkdir(parents=True, exist_ok=True)
    DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = _open_db_connection()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                spool_path TEXT,
                bytes_written INTEGER,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.commit()
    finally:
        conn.close()
    _STORAGE_INITIALIZED = True


def _open_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=max(0.1, SQLITE_BUSY_TIMEOUT_MS / 1000.0),
        isolation_level=None,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    return conn


def _reserve_idempotency_key_sync(key: str) -> bool:
    """Atomically reserve an idempotency key. Returns True if reserved, False if duplicate."""
    _init_storage_sync()
    now = time.time()
    conn = _open_db_connection()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cursor = conn.execute(
            """
            INSERT INTO idempotency_keys (key, status, created_at, updated_at)
            VALUES (?, 'IN_PROGRESS', ?, ?)
            ON CONFLICT(key) DO NOTHING
            """,
            (key, now, now),
        )
        reserved = cursor.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after failed reservation: %s", rb_err)
        raise
    finally:
        conn.close()


def _complete_idempotency_key_sync(key: str, spool_path: str, bytes_written: int) -> None:
    now = time.time()
    conn = _open_db_connection()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'COMPLETED',
                spool_path = ?,
                bytes_written = ?,
                updated_at = ?
            WHERE key = ? AND status = 'IN_PROGRESS'
            """,
            (spool_path, bytes_written, now, key),
        )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after failed completion: %s", rb_err)
        raise
    finally:
        conn.close()


def _release_idempotency_key_sync(key: str) -> None:
    conn = _open_db_connection()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'IN_PROGRESS'",
            (key,),
        )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after failed release: %s", rb_err)
        raise
    finally:
        conn.close()


def _try_acquire_ipc_slot_sync() -> int | None:
    """Try to acquire one OS-level file-lock slot across worker processes."""
    _init_storage_sync()
    slots = max(1, MAX_CONCURRENCY)
    start = os.getpid() % slots
    for offset in range(slots):
        slot_idx = (start + offset) % slots
        slot_path = IPC_LOCK_DIR / f"slot_{slot_idx}.lock"
        fd = os.open(str(slot_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if sys.platform == "win32":
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\x00")
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except OSError:
            os.close(fd)
    return None


def _release_ipc_slot_sync(fd: int) -> None:
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError as exc:
        logger.debug("Error unlocking IPC slot fd=%s: %s", fd, exc)
    finally:
        try:
            os.close(fd)
        except OSError as exc:
            logger.debug("Error closing IPC slot fd=%s: %s", fd, exc)


async def _acquire_concurrency_slot() -> tuple[asyncio.Semaphore, int] | None:
    sem = _get_local_semaphore()
    deadline = time.monotonic() + max(0.0, POOL_ACQUIRE_TIMEOUT)
    try:
        remaining = max(0.0, deadline - time.monotonic())
        await asyncio.wait_for(sem.acquire(), timeout=remaining)
    except asyncio.TimeoutError:
        return None

    try:
        while True:
            fd = await asyncio.to_thread(_try_acquire_ipc_slot_sync)
            if fd is not None:
                return sem, fd
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                sem.release()
                return None
            await asyncio.sleep(min(0.005, remaining))
    except BaseException:
        sem.release()
        raise


async def _release_concurrency_slot(sem: asyncio.Semaphore, fd: int) -> None:
    try:
        await asyncio.to_thread(_release_ipc_slot_sync, fd)
    finally:
        sem.release()


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    try:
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
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        logger.debug("Transport error while sending response status=%s: %s", status, exc)


async def _drain_stream(receive: Receive, more_body: bool) -> None:
    """Drain up to 64 KiB or 200 ms of in-flight frames after a 413 decision."""
    if not more_body:
        return
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        if msg.get("type") == "http.disconnect":
            break
        drained += len(msg.get("body", b""))
        if not msg.get("more_body", False):
            break


def _write_chunk_sync(fh: Any, chunk: bytes) -> None:
    view = memoryview(chunk)
    offset = 0
    step = max(1, STREAM_CHUNK_BYTES)
    while offset < len(view):
        fh.write(view[offset : offset + step])
        offset += step


def _finalize_spool_file_sync(fh: Any, tmp_path: Path, final_path: Path) -> None:
    try:
        fh.flush()
        os.fsync(fh.fileno())
    finally:
        fh.close()
    os.replace(tmp_path, final_path)


def _cleanup_partial_file_sync(fh: Any | None, tmp_path: Path) -> None:
    if fh is not None:
        try:
            fh.close()
        except OSError as exc:
            logger.debug("Error closing partial spool file %s: %s", tmp_path, exc)
    try:
        if tmp_path.exists():
            tmp_path.unlink()
    except OSError as exc:
        logger.debug("Error unlinking partial spool file %s: %s", tmp_path, exc)


async def _handle_ingest(scope: dict[str, Any], receive: Receive, send: Send) -> None:
    headers_map: dict[bytes, bytes] = {}
    for name, value in scope.get("headers", []):
        headers_map[name.lower()] = value

    raw_key = headers_map.get(b"x-idempotency-key", b"").decode("utf-8", errors="replace").strip()
    if not raw_key:
        await _send_json(
            send,
            400,
            {"error": "missing X-Idempotency-Key header"},
            [(b"connection", b"close")],
        )
        return

    raw_cl = headers_map.get(b"content-length")
    if raw_cl is not None:
        try:
            declared_length = int(raw_cl.decode("ascii").strip())
            if declared_length < 0:
                raise ValueError("negative content-length")
        except ValueError:
            await _send_json(
                send,
                400,
                {"error": "invalid Content-Length header"},
                [(b"connection", b"close")],
            )
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "payload too large", "max_ingress_bytes": MAX_INGRESS_BYTES},
                [(b"connection", b"close")],
            )
            return

    try:
        reserved = await asyncio.to_thread(_reserve_idempotency_key_sync, raw_key)
    except sqlite3.Error as exc:
        logger.warning("SQLite error reserving key=%s: %s", raw_key, exc)
        await _send_json(
            send,
            503,
            {"error": "datastore temporarily unavailable"},
            [(b"connection", b"close"), (b"retry-after", b"1")],
        )
        return

    if not reserved:
        await _send_json(
            send,
            409,
            {"error": "duplicate idempotency key", "key": raw_key},
            [(b"connection", b"close")],
        )
        return

    key_digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp_{key_digest}_{uuid.uuid4().hex}.part"
    final_path = SPOOL_DIR / f"{key_digest}.bin"
    fh: Any | None = None
    completed = False
    bytes_read = 0

    try:
        fh = await asyncio.to_thread(open, tmp_path, "wb")
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

        while True:
            remaining = max(0.0, abs_deadline - time.monotonic())
            if remaining <= 0.0:
                raise _RequestTimeoutError("absolute request deadline exceeded")
            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeoutError("transport read deadline exceeded") from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnectError("client disconnected mid-upload")
            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            more_body = bool(message.get("more_body", False))

            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    await _drain_stream(receive, more_body)
                    raise _PayloadTooLargeError("streamed payload exceeds MAX_INGRESS_BYTES")
                await asyncio.to_thread(_write_chunk_sync, fh, chunk)

            if not more_body:
                break

        await asyncio.to_thread(_finalize_spool_file_sync, fh, tmp_path, final_path)
        fh = None

        await asyncio.to_thread(
            _complete_idempotency_key_sync,
            raw_key,
            str(final_path),
            bytes_read,
        )
        completed = True
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "key": raw_key,
                "bytes": bytes_read,
                "spool_file": final_path.name,
            },
        )
    except _PayloadTooLargeError:
        await _send_json(
            send,
            413,
            {"error": "payload too large", "max_ingress_bytes": MAX_INGRESS_BYTES},
            [(b"connection", b"close")],
        )
    except _RequestTimeoutError as exc:
        await _send_json(
            send,
            408,
            {"error": str(exc)},
            [(b"connection", b"close")],
        )
    except (_ClientDisconnectError, ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
        logger.info("Client aborted upload for key=%s after %d bytes", raw_key, bytes_read)
    except sqlite3.Error as exc:
        logger.warning("SQLite error completing key=%s: %s", raw_key, exc)
        await _send_json(
            send,
            503,
            {"error": "datastore temporarily unavailable"},
            [(b"connection", b"close"), (b"retry-after", b"1")],
        )
    except OSError as exc:
        logger.error("I/O error ingesting key=%s: %s", raw_key, exc)
        await _send_json(
            send,
            500,
            {"error": "internal storage error"},
            [(b"connection", b"close")],
        )
    finally:
        if not completed:
            await asyncio.to_thread(_cleanup_partial_file_sync, fh, tmp_path)
            try:
                await asyncio.to_thread(_release_idempotency_key_sync, raw_key)
            except sqlite3.Error as exc:
                logger.warning("Failed to release aborted key=%s: %s", raw_key, exc)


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


async def app(scope: dict[str, Any], receive: Receive, send: Send) -> None:
    """ASGI application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    slot = await _acquire_concurrency_slot()
    if slot is None:
        await _send_json(
            send,
            503,
            {"error": "server overloaded"},
            [(b"connection", b"close"), (b"retry-after", b"1")],
        )
        return

    sem, ipc_fd = slot
    try:
        method = scope.get("method", "").upper()
        path = scope.get("path", "")

        if method == "GET" and path in ("/", "/health"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await _handle_ingest(scope, receive, send)
            return

        await _send_json(
            send,
            404,
            {"error": "not found"},
            [(b"connection", b"close")],
        )
    finally:
        await _release_concurrency_slot(sem, ipc_fd)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=8000,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=max(1, int(TRANSPORT_READ_DEADLINE)),
    )
