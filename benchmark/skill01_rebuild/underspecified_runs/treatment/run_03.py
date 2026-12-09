"""Standalone ASGI streaming ingest service with concurrency and resource bounds."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import tempfile
import time
import uuid
from typing import Any, Awaitable, Callable

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

try:
    import msvcrt
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None  # type: ignore[assignment]

logger = logging.getLogger("ingest_service")

# ---------------------------------------------------------------------------
# Parameterized Bounds & Configuration
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0                   # seconds per read
DEFAULT_ABS_DEADLINE = 30.0                   # seconds total request deadline
DEFAULT_ACQUIRE_TIMEOUT = 0.25                # seconds waiting for pool slot
DEFAULT_DRAIN_BYTES = 64 * 1024               # 64 KiB
DEFAULT_DRAIN_SECONDS = 0.2                   # 200 ms
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))
DRAIN_MAX_BYTES = int(os.getenv("DRAIN_MAX_BYTES", DEFAULT_DRAIN_BYTES))
DRAIN_DEADLINE_SECONDS = float(os.getenv("DRAIN_DEADLINE_SECONDS", DEFAULT_DRAIN_SECONDS))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS))

SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")
IPC_LOCK_DIR = os.getenv(
    "IPC_LOCK_DIR",
    os.path.join(tempfile.gettempdir(), "ingest_service_ipc_slots"),
)

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


class RequestTimeoutError(Exception):
    """Raised when a transport read or absolute request deadline expires."""


class ClientDisconnectError(Exception):
    """Raised when the client disconnects mid-stream."""


class PayloadTooLargeError(Exception):
    """Raised when incoming payload exceeds MAX_INGRESS_BYTES."""

    def __init__(self, more_body: bool) -> None:
        super().__init__("Payload Too Large")
        self.more_body = more_body


class DatastoreContentionError(Exception):
    """Raised when SQLite experiences unrecoverable lock contention."""


# ---------------------------------------------------------------------------
# In-Process + Multi-Process IPC Slot Concurrency Guard
# ---------------------------------------------------------------------------
_PROCESS_SEMAPHORES: dict[int, asyncio.BoundedSemaphore] = {}


def _get_process_semaphore() -> asyncio.BoundedSemaphore:
    """Return a per-event-loop BoundedSemaphore sized to MAX_CONCURRENCY."""
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    sem = _PROCESS_SEMAPHORES.get(loop_id)
    if sem is None:
        sem = asyncio.BoundedSemaphore(max(1, MAX_CONCURRENCY))
        _PROCESS_SEMAPHORES[loop_id] = sem
    return sem


def _try_acquire_ipc_slot_sync() -> int | None:
    """Attempt a non-blocking OS file-lock acquisition across IPC slot files."""
    os.makedirs(IPC_LOCK_DIR, exist_ok=True)
    slot_count = max(1, min(MAX_CONCURRENCY, 512))
    start_idx = int.from_bytes(os.urandom(2), "big") % slot_count

    for offset in range(slot_count):
        slot_idx = (start_idx + offset) % slot_count
        slot_path = os.path.join(IPC_LOCK_DIR, f"slot_{slot_idx}.lock")
        fd: int | None = None
        try:
            fd = os.open(slot_path, os.O_CREAT | os.O_RDWR, 0o600)
            if msvcrt is not None:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\x00")
                    os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return fd
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            return fd
        except OSError:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError as close_err:
                    logger.debug("Ignoring close error on contended slot: %s", close_err)
    return None


def _release_ipc_slot_sync(fd: int) -> None:
    """Unlock and close an acquired IPC slot file descriptor."""
    try:
        if msvcrt is not None:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            except OSError as unlock_err:
                logger.debug("IPC unlock error: %s", unlock_err)
        elif fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError as unlock_err:
                logger.debug("IPC flock unlock error: %s", unlock_err)
    finally:
        try:
            os.close(fd)
        except OSError as close_err:
            logger.debug("IPC close error: %s", close_err)


async def _acquire_concurrency_slot() -> tuple[asyncio.BoundedSemaphore, int] | None:
    """Acquire both the in-process semaphore and a cross-process IPC slot within timeout."""
    sem = _get_process_semaphore()
    deadline = time.monotonic() + CONCURRENCY_ACQUIRE_TIMEOUT
    try:
        await asyncio.wait_for(sem.acquire(), timeout=max(0.001, CONCURRENCY_ACQUIRE_TIMEOUT))
    except asyncio.TimeoutError:
        return None

    ipc_fd: int | None = None
    try:
        while True:
            ipc_fd = await asyncio.to_thread(_try_acquire_ipc_slot_sync)
            if ipc_fd is not None:
                return sem, ipc_fd
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                sem.release()
                return None
            await asyncio.sleep(min(0.01, remaining))
    except BaseException:
        if ipc_fd is not None:
            await asyncio.to_thread(_release_ipc_slot_sync, ipc_fd)
        sem.release()
        raise


async def _release_concurrency_slot(sem: asyncio.BoundedSemaphore, ipc_fd: int) -> None:
    """Release both the IPC slot file lock and the in-process semaphore."""
    try:
        await asyncio.to_thread(_release_ipc_slot_sync, ipc_fd)
    finally:
        sem.release()


# ---------------------------------------------------------------------------
# SQLite Deduplication Store (WAL + Busy Timeout + Atomic State Machine)
# ---------------------------------------------------------------------------
def _open_db() -> sqlite3.Connection:
    """Open a SQLite connection configured for multi-process WAL concurrency."""
    db_parent = os.path.dirname(os.path.abspath(DEDUP_DB_PATH))
    if db_parent:
        os.makedirs(db_parent, exist_ok=True)
    conn = sqlite3.connect(
        DEDUP_DB_PATH,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_db_sync() -> None:
    """Initialize the deduplication table idempotently."""
    os.makedirs(SPOOL_DIR, exist_ok=True)
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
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
        conn.execute("COMMIT;")
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback during init failed: %s", rb_err)
        raise
    finally:
        conn.close()


def _reserve_key_sync(key: str) -> bool:
    """Atomically reserve an idempotency key as IN_PROGRESS before I/O.

    Returns True if reserved, False if the key already exists.
    """
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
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
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO idempotency_keys (key, status, created_at, updated_at)
            VALUES (?, 'IN_PROGRESS', ?, ?);
            """,
            (key, now, now),
        )
        reserved = cur.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback on OperationalError failed: %s", rb_err)
        raise DatastoreContentionError(str(exc)) from exc
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback on Error failed: %s", rb_err)
        raise
    finally:
        conn.close()


def _commit_key_sync(key: str, spool_path: str, bytes_written: int) -> bool:
    """Atomically transition an IN_PROGRESS key to COMPLETED."""
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'COMPLETED',
                spool_path = ?,
                bytes_written = ?,
                updated_at = ?
            WHERE key = ? AND status = 'IN_PROGRESS';
            """,
            (spool_path, bytes_written, now, key),
        )
        committed = cur.rowcount == 1
        conn.execute("COMMIT;")
        return committed
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback on commit OperationalError failed: %s", rb_err)
        raise DatastoreContentionError(str(exc)) from exc
    finally:
        conn.close()


def _abort_key_sync(key: str) -> None:
    """Remove an IN_PROGRESS reservation on client abort, timeout, or 413."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'IN_PROGRESS';",
            (key,),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback on abort failed: %s", rb_err)
        logger.warning("Failed to clean up IN_PROGRESS key %s: %s", key, exc)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# ASGI Response & Transport Helpers
# ---------------------------------------------------------------------------
async def _send_json(
    send: ASGISend,
    status: int,
    payload: dict[str, Any],
    close: bool = False,
) -> None:
    """Send an ASGI JSON response."""
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close:
        headers.append((b"connection", b"close"))
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        logger.debug("Client socket closed while sending response: %s", exc)


async def _drain_request_body(
    receive: ASGIReceive,
    max_bytes: int = DRAIN_MAX_BYTES,
    max_seconds: float = DRAIN_DEADLINE_SECONDS,
) -> None:
    """Drain incoming stream frames in constant memory within strict byte/time bounds."""
    drain_deadline = time.monotonic() + max_seconds
    drained = 0
    while drained < max_bytes:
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


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    """Extract a case-insensitive HTTP header value from ASGI scope headers."""
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1").strip()
    return None


def _remove_file_quietly(path: str | None) -> None:
    """Remove a temporary or orphaned spool file if it exists."""
    if not path:
        return
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError as exc:
        logger.warning("Failed to remove spool file %s: %s", path, exc)


def _write_chunk_sync(fh: Any, data: bytes) -> None:
    """Write a bounded chunk to disk."""
    fh.write(data)


def _finalize_spool_sync(fh: Any, tmp_path: str, final_path: str) -> None:
    """Flush, sync, close, and atomically rename the temporary spool file."""
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


# ---------------------------------------------------------------------------
# Streaming Ingest Handler
# ---------------------------------------------------------------------------
async def _stream_to_spool(
    receive: ASGIReceive,
    tmp_path: str,
    final_path: str,
) -> int:
    """Stream request body to disk under monotonic dual deadlines and byte caps."""
    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    bytes_read = 0
    os.makedirs(SPOOL_DIR, exist_ok=True)
    fh = await asyncio.to_thread(open, tmp_path, "wb")
    closed = False
    try:
        while True:
            remaining_abs = abs_deadline - time.monotonic()
            if remaining_abs <= 0.0:
                raise RequestTimeoutError("Absolute request deadline exceeded")
            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining_abs)

            try:
                msg = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise RequestTimeoutError("Transport read deadline exceeded") from exc
            except (ConnectionResetError, BrokenPipeError, OSError) as exc:
                raise ClientDisconnectError("Client connection reset") from exc

            msg_type = msg.get("type")
            if msg_type == "http.disconnect":
                raise ClientDisconnectError("Client disconnected mid-upload")
            if msg_type != "http.request":
                continue

            chunk = msg.get("body", b"")
            more_body = bool(msg.get("more_body", False))

            # Check accumulated size BEFORE buffering or writing to disk.
            if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                raise PayloadTooLargeError(more_body=more_body)

            if chunk:
                offset = 0
                while offset < len(chunk):
                    piece = chunk[offset : offset + STREAM_CHUNK_BYTES]
                    await asyncio.to_thread(_write_chunk_sync, fh, piece)
                    offset += len(piece)
                bytes_read += len(chunk)

            if not more_body:
                break

        await asyncio.to_thread(_finalize_spool_sync, fh, tmp_path, final_path)
        closed = True
        return bytes_read
    finally:
        if not closed:
            try:
                await asyncio.to_thread(fh.close)
            except OSError as close_err:
                logger.debug("Error closing aborted spool handle: %s", close_err)


async def _handle_ingest(scope: dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
    """Handle POST /api/v1/ingest with concurrency bounds, dedup, and streaming."""
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    # 1. Validate X-Idempotency-Key
    idem_key = _get_header(headers, b"x-idempotency-key")
    if not idem_key:
        await _send_json(send, 400, {"error": "Missing X-Idempotency-Key header"}, close=True)
        return

    # 2. Upfront Content-Length check before reading body or touching DB/disk
    raw_content_length = _get_header(headers, b"content-length")
    if raw_content_length is not None:
        try:
            declared_length = int(raw_content_length)
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"}, close=True)
            return
        if declared_length < 0:
            await _send_json(send, 400, {"error": "Negative Content-Length header"}, close=True)
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)
            return

    # 3. Acquire bounded concurrency slot (in-process + cross-process IPC)
    slot = await _acquire_concurrency_slot()
    if slot is None:
        await _send_json(send, 503, {"error": "Service Unavailable"}, close=True)
        return
    sem, ipc_fd = slot

    tmp_path: str | None = None
    final_path: str | None = None
    reserved = False

    try:
        # 4. Atomic DB reservation BEFORE any file I/O
        try:
            reserved = await asyncio.to_thread(_reserve_key_sync, idem_key)
        except DatastoreContentionError:
            await _send_json(send, 503, {"error": "Datastore busy"}, close=True)
            return

        if not reserved:
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key", "idempotency_key": idem_key},
                close=True,
            )
            return

        # 5. Stream payload to temporary spool file
        key_digest = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()
        tmp_path = os.path.join(SPOOL_DIR, f".tmp_{key_digest}_{uuid.uuid4().hex}")
        final_path = os.path.join(SPOOL_DIR, f"{key_digest}.bin")

        try:
            bytes_written = await _stream_to_spool(receive, tmp_path, final_path)
        except PayloadTooLargeError as exc:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
            reserved = False
            await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)
            if exc.more_body:
                await _drain_request_body(receive)
            return
        except RequestTimeoutError:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
            reserved = False
            await _send_json(send, 408, {"error": "Request Timeout"}, close=True)
            return
        except ClientDisconnectError:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
            reserved = False
            return
        except BaseException:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
            reserved = False
            raise

        # 6. Atomically commit COMPLETED state in SQLite
        try:
            committed = await asyncio.to_thread(
                _commit_key_sync, idem_key, final_path, bytes_written
            )
        except DatastoreContentionError:
            await asyncio.to_thread(_remove_file_quietly, final_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
            reserved = False
            await _send_json(send, 503, {"error": "Datastore busy"}, close=True)
            return

        if not committed:
            await asyncio.to_thread(_remove_file_quietly, final_path)
            await _send_json(send, 409, {"error": "Idempotency state conflict"}, close=True)
            return

        reserved = False
        await _send_json(
            send,
            200,
            {
                "status": "ok",
                "idempotency_key": idem_key,
                "bytes": bytes_written,
            },
        )
    finally:
        if reserved:
            await asyncio.to_thread(_remove_file_quietly, tmp_path)
            await asyncio.to_thread(_abort_key_sync, idem_key)
        await _release_concurrency_slot(sem, ipc_fd)


# ---------------------------------------------------------------------------
# ASGI Entrypoint
# ---------------------------------------------------------------------------
async def app(scope: dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
    """Standalone ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")

    if scope_type == "lifespan":
        while True:
            msg = await receive()
            msg_type = msg.get("type")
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

    method = scope.get("method", "").upper()
    path = scope.get("path", "")

    if method == "GET" and path in ("/", "/health"):
        await _send_json(send, 200, {"status": "ok"})
        return

    if method == "POST" and path == "/api/v1/ingest":
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not Found"}, close=True)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(TRANSPORT_READ_DEADLINE),
    )
