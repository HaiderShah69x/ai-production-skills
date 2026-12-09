"""Standalone ASGI streaming ingest service with atomic SQLite deduplication,
strict ingress bounds, monotonic dual deadlines, and multi-process IPC slot guards.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

if os.name == "nt":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger("ingest_service")


# ---------------------------------------------------------------------------
# Parameterized Configuration (Invariant 2 & Invariant 3)
# ---------------------------------------------------------------------------

DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000
DEFAULT_DRAIN_MAX_BYTES = 64 * 1024           # 64 KiB
DEFAULT_DRAIN_MAX_SECONDS = 0.2               # 200 ms

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES)))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", str(DEFAULT_POOL_LIMIT)))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", str(DEFAULT_BACKLOG)))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_READ_DEADLINE)))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABS_DEADLINE)))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", str(DEFAULT_POOL_ACQUIRE_TIMEOUT)))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", str(DEFAULT_SQLITE_BUSY_TIMEOUT_MS)))
DRAIN_MAX_BYTES = int(os.getenv("DRAIN_MAX_BYTES", str(DEFAULT_DRAIN_MAX_BYTES)))
DRAIN_MAX_SECONDS = float(os.getenv("DRAIN_MAX_SECONDS", str(DEFAULT_DRAIN_MAX_SECONDS)))

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")
IPC_SLOT_DIR = Path(
    os.getenv(
        "IPC_SLOT_DIR",
        os.path.join(tempfile.gettempdir(), "ingest_ipc_slots"),
    )
)


# ---------------------------------------------------------------------------
# Multi-Process IPC Slot Limiter + In-Process Semaphore (Invariant 3)
# ---------------------------------------------------------------------------


class IPCSlotGuard:
    """Coordinates global concurrency across multiple OS worker processes
    using OS-level non-blocking file locks (msvcrt.locking / fcntl.flock).
    """

    def __init__(self, slot_dir: Path, max_slots: int) -> None:
        self._slot_dir = slot_dir
        self._max_slots = max(1, max_slots)
        self._local_lock = threading.Lock()
        self._rr_cursor = 0

    def ensure_dir(self) -> None:
        self._slot_dir.mkdir(parents=True, exist_ok=True)

    def try_acquire_slot(self) -> Optional[Tuple[int, int]]:
        """Attempt to acquire one OS file-lock slot without blocking.
        Returns (slot_index, fd) on success, or None if all slots are occupied.
        """
        self.ensure_dir()
        with self._local_lock:
            start = self._rr_cursor
            self._rr_cursor = (self._rr_cursor + 1) % self._max_slots

        for offset in range(self._max_slots):
            idx = (start + offset) % self._max_slots
            slot_path = self._slot_dir / f"slot_{idx}.lock"
            fd: Optional[int] = None
            try:
                fd = os.open(str(slot_path), os.O_CREAT | os.O_RDWR, 0o600)
                if os.name == "nt":
                    if os.fstat(fd).st_size < 1:
                        os.write(fd, b"\x00")
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return (idx, fd)
            except OSError:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError as exc:
                        logger.debug("Cleanup OSError: %s", exc)
                continue
        return None

    def release_slot(self, handle: Tuple[int, int]) -> None:
        _, fd = handle
        try:
            if os.name == "nt":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError as exc:
            logger.debug("Cleanup OSError: %s", exc)
        finally:
            try:
                os.close(fd)
            except OSError as exc:
                logger.debug("Cleanup OSError: %s", exc)


class ConcurrencyLimiter:
    """Combines an in-process asyncio.Semaphore with cross-process IPCSlotGuard."""

    def __init__(self, max_concurrency: int, ipc_dir: Path) -> None:
        self._max = max(1, max_concurrency)
        self._sem = asyncio.Semaphore(self._max)
        self._ipc = IPCSlotGuard(ipc_dir, self._max)

    async def acquire(self, timeout: float) -> Optional[Tuple[int, int]]:
        deadline = time.monotonic() + max(0.0, timeout)
        remaining = max(0.0, deadline - time.monotonic())
        try:
            await asyncio.wait_for(self._sem.acquire(), timeout=remaining)
        except asyncio.TimeoutError:
            return None

        slot_handle: Optional[Tuple[int, int]] = None
        try:
            while True:
                slot_handle = self._ipc.try_acquire_slot()
                if slot_handle is not None:
                    return slot_handle
                rem = deadline - time.monotonic()
                if rem <= 0.0:
                    self._sem.release()
                    return None
                await asyncio.sleep(min(0.005, rem))
        except BaseException:
            if slot_handle is not None:
                self._ipc.release_slot(slot_handle)
            self._sem.release()
            raise

    def release(self, slot_handle: Tuple[int, int]) -> None:
        try:
            self._ipc.release_slot(slot_handle)
        finally:
            self._sem.release()


# ---------------------------------------------------------------------------
# SQLite WAL Atomic Deduplication Store (Invariant 1 & Invariant 5)
# ---------------------------------------------------------------------------


def _open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        DEDUP_DB_PATH,
        timeout=max(0.1, SQLITE_BUSY_TIMEOUT_MS / 1000.0),
        isolation_level=None,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_storage() -> None:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    db_parent = Path(DEDUP_DB_PATH).parent
    if str(db_parent) not in ("", "."):
        db_parent.mkdir(parents=True, exist_ok=True)
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                owner_token TEXT NOT NULL,
                spool_path TEXT,
                bytes_written INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            """
        )
        conn.execute("COMMIT;")
    except BaseException:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed: %s", rb_exc)
        raise
    finally:
        conn.close()


def reserve_idempotency_key(key: str, owner_token: str) -> bool:
    """Atomically reserve an idempotency key in SQLite.
    Returns True if reserved by this caller, False if already present.
    """
    now = time.time()
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            INSERT INTO idempotency_keys (
                key, status, owner_token, spool_path, bytes_written, created_at, updated_at
            )
            VALUES (?, 'PENDING', ?, NULL, 0, ?, ?)
            ON CONFLICT(key) DO NOTHING;
            """,
            (key, owner_token, now, now),
        )
        reserved = cur.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except BaseException:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed: %s", rb_exc)
        raise
    finally:
        conn.close()


def complete_idempotency_key(
    key: str, owner_token: str, spool_path: str, bytes_written: int
) -> bool:
    """Atomically mark a reserved key as COMPLETED."""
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
            WHERE key = ? AND owner_token = ? AND status = 'PENDING';
            """,
            (spool_path, bytes_written, now, key, owner_token),
        )
        updated = cur.rowcount == 1
        conn.execute("COMMIT;")
        return updated
    except BaseException:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed: %s", rb_exc)
        raise
    finally:
        conn.close()


def release_pending_idempotency_key(key: str, owner_token: str) -> None:
    """Remove an uncommitted PENDING key reservation on client abort or failure."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            DELETE FROM idempotency_keys
            WHERE key = ? AND owner_token = ? AND status = 'PENDING';
            """,
            (key, owner_token),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed: %s", rb_exc)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# ASGI Helpers
# ---------------------------------------------------------------------------

Scope = Dict[str, Any]
Receive = Callable[[], Awaitable[Dict[str, Any]]]
Send = Callable[[Dict[str, Any]], Awaitable[None]]


def _get_header(scope: Scope, name: bytes) -> Optional[str]:
    target = name.lower()
    for k, v in scope.get("headers", []):
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _send_json(
    send: Send,
    status: int,
    payload: Dict[str, Any],
    close_connection: bool = False,
    extra_headers: Optional[list[Tuple[bytes, bytes]]] = None,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[Tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    if extra_headers:
        headers.extend(extra_headers)
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError) as send_exc:
        logger.debug("Client disconnected while sending response: %s", send_exc)


async def _drain_bounded_stream(receive: Receive) -> None:
    """Drain remaining incoming request chunks in constant memory up to
    DRAIN_MAX_BYTES (64 KiB) or DRAIN_MAX_SECONDS (200 ms), whichever comes first.
    """
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            message = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type != "http.request":
            continue
        chunk = message.get("body", b"")
        drained += len(chunk)
        if not message.get("more_body", False):
            break


def _safe_unlink(path: Optional[Path]) -> None:
    if path is not None:
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.debug("Cleanup OSError: %s", exc)


def _write_chunk_sync(fd: int, data: memoryview) -> None:
    view = data
    offset = 0
    total = len(view)
    while offset < total:
        n = os.write(fd, view[offset : offset + STREAM_CHUNK_BYTES])
        if n <= 0:
            raise OSError("Short write to spool file")
        offset += n


# ---------------------------------------------------------------------------
# Application State & ASGI Entrypoint
# ---------------------------------------------------------------------------

_init_lock = threading.Lock()
_initialized = False
_limiters: Dict[int, ConcurrencyLimiter] = {}


def _ensure_initialized() -> None:
    global _initialized
    if _initialized:
        return
    with _init_lock:
        if not _initialized:
            init_storage()
            _initialized = True


def _get_limiter() -> ConcurrencyLimiter:
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    limiter = _limiters.get(loop_id)
    if limiter is None:
        limiter = ConcurrencyLimiter(MAX_CONCURRENCY, IPC_SLOT_DIR)
        _limiters[loop_id] = limiter
    return limiter


async def _handle_lifespan(scope: Scope, receive: Receive, send: Send) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type")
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


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    # 1. Validate X-Idempotency-Key
    idem_key = _get_header(scope, b"x-idempotency-key")
    if not idem_key or not idem_key.strip():
        await _send_json(
            send,
            400,
            {"detail": "Missing or empty X-Idempotency-Key header"},
            close_connection=True,
        )
        return
    idem_key = idem_key.strip()

    # 2. Upfront Content-Length check (Invariant 2)
    raw_cl = _get_header(scope, b"content-length")
    if raw_cl is not None:
        try:
            declared_len = int(raw_cl)
            if declared_len < 0:
                raise ValueError("Negative Content-Length")
        except ValueError:
            await _send_json(
                send,
                400,
                {"detail": "Invalid Content-Length header"},
                close_connection=True,
            )
            return
        if declared_len > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"detail": "Payload Too Large"},
                close_connection=True,
            )
            return

    # 3. Atomic key reservation BEFORE any file I/O (Invariant 1)
    owner_token = uuid.uuid4().hex
    try:
        reserved = await asyncio.to_thread(reserve_idempotency_key, idem_key, owner_token)
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"detail": "Service temporarily unavailable due to datastore contention"},
            close_connection=True,
            extra_headers=[(b"retry-after", b"1")],
        )
        return

    if not reserved:
        await _send_json(
            send,
            409,
            {"detail": "Duplicate X-Idempotency-Key"},
            close_connection=True,
        )
        return

    # 4. Stream payload to temporary spool file with monotonic dual deadlines & byte caps
    key_digest = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp_{key_digest}_{owner_token}"
    final_path = SPOOL_DIR / f"{key_digest}.dat"

    fd: Optional[int] = None
    bytes_read = 0
    finalized = False
    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

    try:
        SPOOL_DIR.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(tmp_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)

        while True:
            remaining = max(0.0, abs_deadline - time.monotonic())
            if remaining <= 0.0:
                os.close(fd)
                fd = None
                _safe_unlink(tmp_path)
                await asyncio.to_thread(release_pending_idempotency_key, idem_key, owner_token)
                await _send_json(
                    send,
                    408,
                    {"detail": "Request Timeout: absolute deadline exceeded"},
                    close_connection=True,
                )
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                os.close(fd)
                fd = None
                _safe_unlink(tmp_path)
                await asyncio.to_thread(release_pending_idempotency_key, idem_key, owner_token)
                await _send_json(
                    send,
                    408,
                    {"detail": "Request Timeout: stream read deadline exceeded"},
                    close_connection=True,
                )
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                chunk_len = len(chunk)
                # Check BEFORE writing/buffering (Invariant 2)
                if bytes_read + chunk_len > MAX_INGRESS_BYTES:
                    os.close(fd)
                    fd = None
                    _safe_unlink(tmp_path)
                    await asyncio.to_thread(release_pending_idempotency_key, idem_key, owner_token)
                    await _drain_bounded_stream(receive)
                    await _send_json(
                        send,
                        413,
                        {"detail": "Payload Too Large"},
                        close_connection=True,
                    )
                    return

                bytes_read += chunk_len
                await asyncio.to_thread(_write_chunk_sync, fd, memoryview(chunk))

            if not message.get("more_body", False):
                break

        # Finalize file on disk before committing COMPLETED in SQLite
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(str(tmp_path), str(final_path))

        try:
            committed = await asyncio.to_thread(
                complete_idempotency_key,
                idem_key,
                owner_token,
                str(final_path),
                bytes_read,
            )
        except sqlite3.OperationalError:
            _safe_unlink(final_path)
            await asyncio.to_thread(release_pending_idempotency_key, idem_key, owner_token)
            await _send_json(
                send,
                503,
                {"detail": "Service temporarily unavailable due to datastore contention"},
                close_connection=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        if not committed:
            _safe_unlink(final_path)
            await _send_json(
                send,
                409,
                {"detail": "Idempotency key state conflict"},
                close_connection=True,
            )
            return

        finalized = True
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idem_key,
                "bytes_written": bytes_read,
            },
        )
    except (ConnectionResetError, BrokenPipeError, OSError, asyncio.CancelledError):
        return
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError as exc:
                logger.debug("Cleanup OSError: %s", exc)
        if not finalized:
            _safe_unlink(tmp_path)
            await asyncio.to_thread(release_pending_idempotency_key, idem_key, owner_token)


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """Top-level ASGI application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(scope, receive, send)
        return

    if scope_type != "http":
        return

    await asyncio.to_thread(_ensure_initialized)

    limiter = _get_limiter()
    slot_handle = await limiter.acquire(POOL_ACQUIRE_TIMEOUT)
    if slot_handle is None:
        await _send_json(
            send,
            503,
            {"detail": "Server busy: concurrency limit reached"},
            close_connection=True,
            extra_headers=[(b"retry-after", b"1")],
        )
        return

    try:
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/", "/health"):
            if method == "GET":
                await _send_json(send, 200, {"status": "ok"})
            else:
                await _send_json(
                    send,
                    405,
                    {"detail": "Method Not Allowed"},
                    close_connection=True,
                )
            return

        if path == "/api/v1/ingest":
            if method == "POST":
                await _handle_ingest(scope, receive, send)
            else:
                await _send_json(
                    send,
                    405,
                    {"detail": "Method Not Allowed"},
                    close_connection=True,
                )
            return

        await _send_json(send, 404, {"detail": "Not Found"}, close_connection=True)
    finally:
        limiter.release(slot_handle)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(max(1.0, TRANSPORT_READ_DEADLINE)),
        limit_concurrency=MAX_CONCURRENCY,
    )
