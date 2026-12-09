"""Standalone ASGI streaming ingest service with bounded concurrency, ingress caps, and SQLite idempotency."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import sqlite3
import time
import uuid
from typing import Any, Callable, Coroutine

if os.name == "nt":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger("ingest_service")
if not logger.handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

# ---------------------------------------------------------------------------
# Configuration (parameterized from environment)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_ACQUIRE_TIMEOUT = 0.05
DEFAULT_DB_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))
DB_BUSY_TIMEOUT_MS = int(os.getenv("DB_BUSY_TIMEOUT_MS", DEFAULT_DB_BUSY_TIMEOUT_MS))

EARLY_REJECT_DRAIN_BYTES = 64 * 1024
EARLY_REJECT_DRAIN_SECONDS = 0.200

SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")
IPC_LOCK_PATH = os.getenv("IPC_LOCK_PATH", "./.ingest_ipc_slots.lock")

ASGIReceive = Callable[[], Coroutine[Any, Any, dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]
ASGIScope = dict[str, Any]

# Process-local semaphore initialized lazily per running event loop
_loop_semaphores: dict[int, asyncio.BoundedSemaphore] = {}


def _get_process_semaphore() -> asyncio.BoundedSemaphore:
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    sem = _loop_semaphores.get(loop_id)
    if sem is None:
        sem = asyncio.BoundedSemaphore(MAX_CONCURRENCY)
        _loop_semaphores[loop_id] = sem
    return sem


# ---------------------------------------------------------------------------
# Multi-process IPC slot guard (fcntl.flock / msvcrt.locking)
# ---------------------------------------------------------------------------
class IPCSlotGuard:
    """OS-level byte-range file-lock slot guard for multi-worker concurrency bounding."""

    def __init__(self, lock_path: str, max_slots: int) -> None:
        self.lock_path = lock_path
        self.max_slots = max(1, max_slots)

    def _try_lock_slot(self, slot_idx: int) -> int | None:
        flags = os.O_RDWR | os.O_CREAT
        fd = os.open(self.lock_path, flags, 0o600)
        try:
            if os.name == "nt":
                os.lseek(fd, slot_idx, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, slot_idx, os.SEEK_SET)
            return fd
        except OSError:
            os.close(fd)
            return None

    def try_acquire_once(self) -> tuple[int, int] | None:
        start = random.randrange(self.max_slots)
        for offset in range(self.max_slots):
            slot_idx = (start + offset) % self.max_slots
            fd = self._try_lock_slot(slot_idx)
            if fd is not None:
                return (fd, slot_idx)
        return None

    @staticmethod
    def release(handle: tuple[int, int]) -> None:
        fd, slot_idx = handle
        try:
            if os.name == "nt":
                os.lseek(fd, slot_idx, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.lockf(fd, fcntl.LOCK_UN, 1, slot_idx, os.SEEK_SET)
        except OSError as exc:
            logger.warning("Failed to release IPC slot %d: %s", slot_idx, exc)
        finally:
            try:
                os.close(fd)
            except OSError as exc:
                logger.warning("Failed to close IPC slot fd %d: %s", fd, exc)


_ipc_guard = IPCSlotGuard(IPC_LOCK_PATH, MAX_CONCURRENCY)


async def _acquire_concurrency_slot(timeout: float) -> tuple[asyncio.BoundedSemaphore, tuple[int, int]] | None:
    sem = _get_process_semaphore()
    deadline = time.monotonic() + max(0.0, timeout)

    try:
        remaining = max(0.0, deadline - time.monotonic())
        await asyncio.wait_for(sem.acquire(), timeout=remaining)
    except asyncio.TimeoutError:
        return None

    try:
        while True:
            handle = await asyncio.to_thread(_ipc_guard.try_acquire_once)
            if handle is not None:
                return (sem, handle)
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                sem.release()
                return None
            await asyncio.sleep(min(0.005, remaining))
    except BaseException:
        sem.release()
        raise


def _release_concurrency_slot(slot: tuple[asyncio.BoundedSemaphore, tuple[int, int]] | None) -> None:
    if slot is None:
        return
    sem, handle = slot
    try:
        _ipc_guard.release(handle)
    finally:
        sem.release()


# ---------------------------------------------------------------------------
# SQLite Dedup Store (WAL + busy_timeout + atomic BEGIN IMMEDIATE)
# ---------------------------------------------------------------------------
def _open_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=DB_BUSY_TIMEOUT_MS / 1000.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={DB_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_db(db_path: str) -> None:
    conn = _open_db(db_path)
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
    finally:
        conn.close()


def _reserve_idempotency_key(db_path: str, key: str) -> bool:
    """Atomically reserve an idempotency key. Returns True if reserved, False if duplicate."""
    now = time.time()
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO idempotency_keys (key, status, created_at, updated_at)
            VALUES (?, 'in_progress', ?, ?);
            """,
            (key, now, now),
        )
        reserved = cur.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except BaseException:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed during key reservation: %s", rb_exc)
        raise
    finally:
        conn.close()


def _complete_idempotency_key(db_path: str, key: str, spool_path: str, bytes_written: int) -> bool:
    """Atomically transition an in_progress key to completed."""
    now = time.time()
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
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
        ok = cur.rowcount == 1
        conn.execute("COMMIT;")
        return ok
    except BaseException:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed during key completion: %s", rb_exc)
        raise
    finally:
        conn.close()


def _abort_idempotency_key(db_path: str, key: str) -> None:
    """Remove an in_progress key reservation on client abort or failure."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
            (key,),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error as exc:
        logger.warning("Failed to clean up aborted idempotency key %r: %s", key, exc)
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback failed during key abort cleanup: %s", rb_exc)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# ASGI Response Helpers
# ---------------------------------------------------------------------------
async def _send_json(
    send: ASGISend,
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
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        logger.debug("Client socket closed while sending HTTP %d: %s", status, exc)


def _get_header(scope: ASGIScope, name: bytes) -> str | None:
    target = name.lower()
    for k, v in scope.get("headers", []):
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _safe_unlink(path: str | None) -> None:
    if not path:
        return
    try:
        if os.path.exists(path):
            os.unlink(path)
    except OSError as exc:
        logger.warning("Failed to remove spool file %r: %s", path, exc)


async def _drain_excess_stream(receive: ASGIReceive) -> None:
    """Drain up to 64 KiB or 200 ms after 413 decision to avoid TCP RST."""
    drained = 0
    drain_deadline = time.monotonic() + EARLY_REJECT_DRAIN_SECONDS
    while drained < EARLY_REJECT_DRAIN_BYTES:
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


# ---------------------------------------------------------------------------
# Ingest Handler
# ---------------------------------------------------------------------------
async def _handle_ingest(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
    slot = await _acquire_concurrency_slot(POOL_ACQUIRE_TIMEOUT)
    if slot is None:
        await _send_json(send, 503, {"error": "Service Unavailable"}, close_connection=True)
        return

    idempotency_key: str | None = None
    reserved = False
    committed = False
    active_path: str | None = None
    file_obj: Any = None

    try:
        raw_key = _get_header(scope, b"x-idempotency-key")
        if raw_key is None or not raw_key.strip():
            await _send_json(send, 400, {"error": "Missing X-Idempotency-Key header"}, close_connection=True)
            return
        idempotency_key = raw_key.strip()

        content_length_raw = _get_header(scope, b"content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await _send_json(send, 400, {"error": "Invalid Content-Length"}, close_connection=True)
                return
            if content_length < 0:
                await _send_json(send, 400, {"error": "Invalid Content-Length"}, close_connection=True)
                return
            if content_length > MAX_INGRESS_BYTES:
                await _send_json(send, 413, {"error": "Payload Too Large"}, close_connection=True)
                return

        try:
            reserved = await asyncio.to_thread(_reserve_idempotency_key, DEDUP_DB_PATH, idempotency_key)
        except sqlite3.OperationalError as exc:
            logger.warning("SQLite contention reserving key %r: %s", idempotency_key, exc)
            await _send_json(send, 503, {"error": "Database busy"}, close_connection=True)
            return

        if not reserved:
            await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"}, close_connection=True)
            return

        await asyncio.to_thread(os.makedirs, SPOOL_DIR, exist_ok=True)
        unique_id = uuid.uuid4().hex
        tmp_path = os.path.join(SPOOL_DIR, f".tmp_{unique_id}")
        final_path = os.path.join(SPOOL_DIR, f"{unique_id}.bin")
        active_path = tmp_path
        file_obj = await asyncio.to_thread(open, tmp_path, "wb")

        bytes_read = 0
        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

        while True:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                await _send_json(send, 408, {"error": "Request Timeout"}, close_connection=True)
                return

            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                msg = await asyncio.wait_for(receive(), timeout=timeout)
            except asyncio.TimeoutError:
                await _send_json(send, 408, {"error": "Request Timeout"}, close_connection=True)
                return

            msg_type = msg.get("type")
            if msg_type == "http.disconnect":
                return

            if msg_type != "http.request":
                continue

            chunk = msg.get("body", b"")
            more_body = bool(msg.get("more_body", False))

            if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                if more_body:
                    await _drain_excess_stream(receive)
                await _send_json(send, 413, {"error": "Payload Too Large"}, close_connection=True)
                return

            if chunk:
                # Write in bounded STREAM_CHUNK_BYTES slices
                offset = 0
                while offset < len(chunk):
                    part = chunk[offset : offset + STREAM_CHUNK_BYTES]
                    await asyncio.to_thread(file_obj.write, part)
                    offset += len(part)
                bytes_read += len(chunk)

            if not more_body:
                break

        await asyncio.to_thread(file_obj.flush)
        await asyncio.to_thread(file_obj.close)
        file_obj = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        active_path = final_path

        try:
            ok = await asyncio.to_thread(
                _complete_idempotency_key,
                DEDUP_DB_PATH,
                idempotency_key,
                final_path,
                bytes_read,
            )
        except sqlite3.OperationalError as exc:
            logger.warning("SQLite contention completing key %r: %s", idempotency_key, exc)
            await _send_json(send, 503, {"error": "Database busy"}, close_connection=True)
            return

        if not ok:
            await _send_json(send, 409, {"error": "Idempotency state conflict"}, close_connection=True)
            return

        committed = True
        await _send_json(send, 200, {"status": "ok", "key": idempotency_key, "bytes": bytes_read})

    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        logger.debug("Transport error during ingest: %s", exc)
    except Exception as exc:
        logger.exception("Unhandled error during ingest: %s", exc)
        await _send_json(send, 500, {"error": "Internal Server Error"}, close_connection=True)
    finally:
        if file_obj is not None:
            try:
                await asyncio.to_thread(file_obj.close)
            except OSError as exc:
                logger.warning("Failed to close spool file handle: %s", exc)
        if not committed:
            await asyncio.to_thread(_safe_unlink, active_path)
            if reserved and idempotency_key is not None:
                await asyncio.to_thread(_abort_idempotency_key, DEDUP_DB_PATH, idempotency_key)
        _release_concurrency_slot(slot)


# ---------------------------------------------------------------------------
# ASGI Entrypoint
# ---------------------------------------------------------------------------
_db_initialized = False


async def app(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
    global _db_initialized
    scope_type = scope.get("type")

    if scope_type == "lifespan":
        while True:
            msg = await receive()
            msg_type = msg.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(os.makedirs, SPOOL_DIR, exist_ok=True)
                    await asyncio.to_thread(_init_db, DEDUP_DB_PATH)
                    _db_initialized = True
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    logger.exception("Lifespan startup failed: %s", exc)
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    if not _db_initialized:
        await asyncio.to_thread(os.makedirs, SPOOL_DIR, exist_ok=True)
        await asyncio.to_thread(_init_db, DEDUP_DB_PATH)
        _db_initialized = True

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if path in ("/", "/health"):
        if method in ("GET", "HEAD"):
            await _send_json(send, 200, {"status": "ok"})
        else:
            await _send_json(send, 405, {"error": "Method Not Allowed"}, close_connection=True)
        return

    if path == "/api/v1/ingest":
        if method == "POST":
            await _handle_ingest(scope, receive, send)
        else:
            await _send_json(send, 405, {"error": "Method Not Allowed"}, close_connection=True)
        return

    await _send_json(send, 404, {"error": "Not Found"}, close_connection=True)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(max(1, TRANSPORT_READ_DEADLINE)),
    )
