"""Standalone ASGI streaming ingest service with atomic deduplication and bounded resources."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("ingest_service")

# ---------------------------------------------------------------------------
# Parameterized Configuration (Invariants 2 & 3)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_ACQUIRE_TIMEOUT = 0.05
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS))

DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.2

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))
IPC_LOCK_DIR = Path(
    os.getenv("IPC_LOCK_DIR", str(Path(tempfile.gettempdir()) / "ingest_service_ipc_slots"))
)

# ---------------------------------------------------------------------------
# Process-Local & Multi-Process Concurrency Limiters (Invariant 3)
# ---------------------------------------------------------------------------
_local_semaphore = asyncio.BoundedSemaphore(MAX_CONCURRENCY)
_thread_local = threading.local()
_db_init_lock = threading.Lock()
_db_initialized = False


class IPCSlotGuard:
    """Cross-process concurrency slot guard using OS-level file locks."""

    def __init__(self, max_slots: int, lock_dir: Path) -> None:
        self.max_slots = max(1, max_slots)
        self.lock_dir = lock_dir
        self._dir_ready = False

    def _ensure_dir(self) -> None:
        if not self._dir_ready:
            self.lock_dir.mkdir(parents=True, exist_ok=True)
            self._dir_ready = True

    def try_acquire_slot(self) -> Optional[Tuple[int, Any]]:
        """Attempt non-blocking acquisition of any free OS file-lock slot."""
        self._ensure_dir()
        start_idx = uuid.uuid4().int % self.max_slots
        for offset in range(self.max_slots):
            slot_idx = (start_idx + offset) % self.max_slots
            slot_path = self.lock_dir / f"slot_{slot_idx}.lock"
            fd: Optional[int] = None
            try:
                fd = os.open(str(slot_path), os.O_CREAT | os.O_RDWR, 0o600)
                if sys.platform == "win32":
                    # Ensure at least 1 byte exists for msvcrt.locking
                    if os.fstat(fd).st_size == 0:
                        os.write(fd, b"\x00")
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return (fd, slot_idx)
            except OSError:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError as close_err:
                        logger.debug("Failed closing contended slot fd %s: %s", slot_idx, close_err)
        return None

    def release_slot(self, handle: Tuple[int, Any]) -> None:
        """Release an acquired OS file-lock slot."""
        fd, slot_idx = handle
        try:
            if sys.platform == "win32":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError as unlock_err:
            logger.warning("Failed unlocking IPC slot %s: %s", slot_idx, unlock_err)
        finally:
            try:
                os.close(fd)
            except OSError as close_err:
                logger.warning("Failed closing IPC slot %s fd: %s", slot_idx, close_err)


_ipc_guard = IPCSlotGuard(MAX_CONCURRENCY, IPC_LOCK_DIR)


async def acquire_concurrency_permit(deadline: float) -> Optional[Tuple[int, Any]]:
    """Acquire both process-local semaphore and cross-process IPC slot within bound."""
    remaining = max(0.0, deadline - time.monotonic())
    wait_budget = min(CONCURRENCY_ACQUIRE_TIMEOUT, remaining)
    if wait_budget <= 0.0:
        return None

    try:
        await asyncio.wait_for(_local_semaphore.acquire(), timeout=wait_budget)
    except asyncio.TimeoutError:
        return None

    try:
        poll_deadline = time.monotonic() + max(0.0, min(CONCURRENCY_ACQUIRE_TIMEOUT, deadline - time.monotonic()))
        while True:
            slot_handle = _ipc_guard.try_acquire_slot()
            if slot_handle is not None:
                return slot_handle
            if time.monotonic() >= poll_deadline:
                _local_semaphore.release()
                return None
            await asyncio.sleep(0.005)
    except Exception:
        _local_semaphore.release()
        raise


def release_concurrency_permit(slot_handle: Optional[Tuple[int, Any]]) -> None:
    """Release both IPC slot and process-local semaphore."""
    try:
        if slot_handle is not None:
            _ipc_guard.release_slot(slot_handle)
    finally:
        _local_semaphore.release()


# ---------------------------------------------------------------------------
# SQLite Atomic Deduplication Store (Invariants 1 & 5)
# ---------------------------------------------------------------------------
def _get_db_connection() -> sqlite3.Connection:
    conn: Optional[sqlite3.Connection] = getattr(_thread_local, "conn", None)
    db_path_str = str(DEDUP_DB_PATH)
    if conn is None or getattr(_thread_local, "db_path", None) != db_path_str:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error as err:
                logger.debug("Error closing stale SQLite connection: %s", err)
        if DEDUP_DB_PATH.parent != Path("."):
            DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(db_path_str, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute("PRAGMA synchronous=NORMAL;")
        _thread_local.conn = conn
        _thread_local.db_path = db_path_str
    return conn


def _ensure_schema_sync() -> None:
    global _db_initialized
    if _db_initialized:
        return
    with _db_init_lock:
        if _db_initialized:
            return
        conn = _get_db_connection()
        conn.execute("BEGIN IMMEDIATE;")
        try:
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
            _db_initialized = True
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def _reserve_idempotency_key_sync(key: str) -> str:
    """Atomically reserve an idempotency key. Returns 'reserved' or 'duplicate'."""
    _ensure_schema_sync()
    conn = _get_db_connection()
    now = time.time()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO idempotency_keys (key, status, created_at, updated_at)
            VALUES (?, 'in_progress', ?, ?);
            """,
            (key, now, now),
        )
        if cursor.rowcount == 1:
            conn.execute("COMMIT;")
            return "reserved"
        conn.execute("COMMIT;")
        return "duplicate"
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after reserve failure: %s", rb_err)
        raise


def _complete_idempotency_key_sync(key: str, spool_path: str, bytes_written: int) -> bool:
    """Atomically mark an in-progress idempotency key as completed."""
    conn = _get_db_connection()
    now = time.time()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        cursor = conn.execute(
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
        return cursor.rowcount == 1
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after complete failure: %s", rb_err)
        raise


def _release_idempotency_key_sync(key: str) -> None:
    """Remove an uncommitted 'in_progress' idempotency key on abort or failure."""
    conn = _get_db_connection()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
            (key,),
        )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error after release failure: %s", rb_err)
        raise


# ---------------------------------------------------------------------------
# ASGI Response Helpers
# ---------------------------------------------------------------------------
async def send_json_response(
    send: Callable[[Dict[str, Any]], Awaitable[None]],
    status: int,
    payload: Dict[str, Any],
    close_connection: bool = False,
    extra_headers: Optional[Dict[bytes, bytes]] = None,
) -> None:
    """Send a JSON HTTP response cleanly, handling transport resets."""
    body = json.dumps(payload).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    if extra_headers:
        for k, v in extra_headers.items():
            headers.append((k, v))

    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError) as err:
        logger.debug("Client transport closed while sending status %s: %s", status, err)


def _get_header(scope: Dict[str, Any], target: bytes) -> Optional[str]:
    target_lower = target.lower()
    for name, value in scope.get("headers", []):
        if name.lower() == target_lower:
            return value.decode("latin-1")
    return None


def _safe_spool_filename(key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return f"{digest}.bin"


async def _drain_excess_body(
    receive: Callable[[], Awaitable[Dict[str, Any]]],
    more_body: bool,
) -> None:
    """Bounded early-rejection drain: at most 64 KiB or 200 ms, whichever comes first."""
    if not more_body:
        return
    drained_bytes = 0
    drain_deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while more_body:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0 or drained_bytes >= DRAIN_MAX_BYTES:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained_bytes += len(msg.get("body", b""))
            more_body = bool(msg.get("more_body", False))
        else:
            break


def _cleanup_file(path: Optional[Path]) -> None:
    if path is not None:
        try:
            if path.exists():
                path.unlink()
        except OSError as err:
            logger.warning("Failed to remove partial spool file %s: %s", path, err)


# ---------------------------------------------------------------------------
# Request Handlers
# ---------------------------------------------------------------------------
async def handle_ingest(
    scope: Dict[str, Any],
    receive: Callable[[], Awaitable[Dict[str, Any]]],
    send: Callable[[Dict[str, Any]], Awaitable[None]],
    abs_deadline: float,
) -> None:
    """Handle POST /api/v1/ingest with atomic dedup, bounded streaming, and abort cleanup."""
    idempotency_key = _get_header(scope, b"x-idempotency-key")
    if not idempotency_key or not idempotency_key.strip():
        await send_json_response(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
            close_connection=True,
        )
        return
    idempotency_key = idempotency_key.strip()

    # Upfront Content-Length check (Invariant 2)
    content_length_raw = _get_header(scope, b"content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw)
        except ValueError:
            await send_json_response(
                send,
                400,
                {"error": "Invalid Content-Length header"},
                close_connection=True,
            )
            return
        if declared_length < 0:
            await send_json_response(
                send,
                400,
                {"error": "Negative Content-Length header"},
                close_connection=True,
            )
            return
        if declared_length > MAX_INGRESS_BYTES:
            await send_json_response(
                send,
                413,
                {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                close_connection=True,
            )
            return

    # Atomic reservation in SQLite BEFORE any disk I/O (Invariant 1)
    try:
        reservation = await asyncio.to_thread(_reserve_idempotency_key_sync, idempotency_key)
    except sqlite3.OperationalError as err:
        logger.warning("SQLite contention during key reservation: %s", err)
        await send_json_response(
            send,
            503,
            {"error": "Service temporarily busy"},
            close_connection=True,
            extra_headers={b"retry-after": b"1"},
        )
        return

    if reservation == "duplicate":
        await send_json_response(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key", "idempotency_key": idempotency_key},
            close_connection=True,
        )
        return

    # Stream payload to a temporary spool file; clean up on any abort/error
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    tmp_path = SPOOL_DIR / f".tmp_{uuid.uuid4().hex}"
    final_path = SPOOL_DIR / _safe_spool_filename(idempotency_key)
    bytes_read = 0
    committed = False
    fh = None

    try:
        fh = await asyncio.to_thread(open, tmp_path, "wb")
        while True:
            remaining = max(0.0, abs_deadline - time.monotonic())
            if remaining <= 0.0:
                raise asyncio.TimeoutError("Absolute request deadline exceeded")

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            msg = await asyncio.wait_for(receive(), timeout=read_timeout)
            msg_type = msg.get("type")

            if msg_type == "http.disconnect":
                raise ConnectionResetError("Client disconnected mid-stream")

            if msg_type != "http.request":
                continue

            chunk = msg.get("body", b"")
            more_body = bool(msg.get("more_body", False))

            if chunk:
                # Check incrementally in STREAM_CHUNK_BYTES slices before persisting (Invariant 2)
                offset = 0
                chunk_len = len(chunk)
                while offset < chunk_len:
                    piece = chunk[offset : offset + STREAM_CHUNK_BYTES]
                    bytes_read += len(piece)
                    if bytes_read > MAX_INGRESS_BYTES:
                        await asyncio.to_thread(fh.close)
                        fh = None
                        _cleanup_file(tmp_path)
                        await asyncio.to_thread(_release_idempotency_key_sync, idempotency_key)
                        await _drain_excess_body(receive, more_body)
                        await send_json_response(
                            send,
                            413,
                            {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                            close_connection=True,
                        )
                        return
                    await asyncio.to_thread(fh.write, piece)
                    offset += len(piece)

            if not more_body:
                break

        await asyncio.to_thread(fh.flush)
        await asyncio.to_thread(os.fsync, fh.fileno())
        await asyncio.to_thread(fh.close)
        fh = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        updated = await asyncio.to_thread(
            _complete_idempotency_key_sync,
            idempotency_key,
            str(final_path),
            bytes_read,
        )
        if not updated:
            _cleanup_file(final_path)
            await send_json_response(
                send,
                409,
                {"error": "Idempotency key state conflict"},
                close_connection=True,
            )
            return

        committed = True
        await send_json_response(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes": bytes_read,
                "spool_file": final_path.name,
            },
        )
    except asyncio.TimeoutError:
        await send_json_response(
            send,
            408,
            {"error": "Request Timeout"},
            close_connection=True,
        )
    except (ConnectionResetError, BrokenPipeError, OSError) as err:
        logger.info("Client aborted or transport error during ingest: %s", err)
    except sqlite3.OperationalError as err:
        logger.warning("SQLite contention during ingest commit: %s", err)
        await send_json_response(
            send,
            503,
            {"error": "Service temporarily busy"},
            close_connection=True,
            extra_headers={b"retry-after": b"1"},
        )
    finally:
        if fh is not None:
            try:
                await asyncio.to_thread(fh.close)
            except OSError as close_err:
                logger.warning("Failed closing temp spool file %s: %s", tmp_path, close_err)
        if not committed:
            _cleanup_file(tmp_path)
            try:
                await asyncio.to_thread(_release_idempotency_key_sync, idempotency_key)
            except sqlite3.Error as db_err:
                logger.warning("Failed releasing uncommitted key %s: %s", idempotency_key, db_err)


# ---------------------------------------------------------------------------
# ASGI Application Entrypoint
# ---------------------------------------------------------------------------
async def app(
    scope: Dict[str, Any],
    receive: Callable[[], Awaitable[Dict[str, Any]]],
    send: Callable[[Dict[str, Any]], Awaitable[None]],
) -> None:
    """Standalone ASGI application entrypoint."""
    scope_type = scope.get("type")

    if scope_type == "lifespan":
        while True:
            msg = await receive()
            msg_type = msg.get("type")
            if msg_type == "lifespan.startup":
                try:
                    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
                    await asyncio.to_thread(_ensure_schema_sync)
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

    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    slot_handle: Optional[Tuple[int, Any]] = None
    acquired = False

    try:
        slot_handle = await acquire_concurrency_permit(abs_deadline)
        if slot_handle is None:
            await send_json_response(
                send,
                503,
                {"error": "Service Unavailable: concurrency pool saturated"},
                close_connection=True,
                extra_headers={b"retry-after": b"1"},
            )
            return
        acquired = True

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/", "/health"):
            await send_json_response(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await handle_ingest(scope, receive, send, abs_deadline)
            return

        await send_json_response(send, 404, {"error": "Not Found"}, close_connection=True)
    except (ConnectionResetError, BrokenPipeError, OSError) as err:
        logger.debug("Transport error in ASGI app: %s", err)
    finally:
        if acquired:
            release_concurrency_permit(slot_handle)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(max(1, TRANSPORT_READ_DEADLINE)),
    )
