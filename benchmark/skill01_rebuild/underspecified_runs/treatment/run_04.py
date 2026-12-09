"""Standalone ASGI streaming ingest service with atomic deduplication and resource bounds."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

if os.name == "nt":
    import msvcrt
else:
    import fcntl

# ---------------------------------------------------------------------------
# Configuration (parameterized from environment)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65536            # 64 KiB
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT = 0.05    # 50 ms
DEFAULT_SOCKET_BACKLOG = 128
DEFAULT_TRANSPORT_READ_DEADLINE = 5.0         # seconds per read
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 30.0      # seconds total per request
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
CONCURRENCY_ACQUIRE_TIMEOUT = float(
    os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT)
)
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_SOCKET_BACKLOG))
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_TRANSPORT_READ_DEADLINE)
)
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABSOLUTE_REQUEST_DEADLINE)
)
SQLITE_BUSY_TIMEOUT_MS = int(
    os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS)
)

# Early-rejection drain bounds (Invariant 2)
EARLY_REJECT_DRAIN_BYTES = 65536
EARLY_REJECT_DRAIN_SECONDS = 0.200

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))
IPC_LOCK_DIR = SPOOL_DIR / ".ipc_slots"

ASGIReceive = Callable[[], Awaitable[Dict[str, Any]]]
ASGISend = Callable[[Dict[str, Any]], Awaitable[None]]

_INIT_LOCK = asyncio.Lock()
_INITIALIZED = False
_LOCAL_SEMAPHORE = asyncio.BoundedSemaphore(MAX_CONCURRENCY)
_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Multi-Process IPC Slot Limiter (Invariant 3)
# ---------------------------------------------------------------------------
class _IPCSlotGuard:
    """Acquires one of MAX_CONCURRENCY OS-level file-lock slots across workers."""

    def __init__(self, slot_dir: Path, max_slots: int) -> None:
        self._slot_dir = slot_dir
        self._max_slots = max(1, max_slots)
        self._fd: Optional[int] = None
        self._sem_acquired = False

    def _try_lock_slot(self, slot_idx: int) -> Optional[int]:
        slot_path = self._slot_dir / f"slot_{slot_idx}.lock"
        fd = os.open(str(slot_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if os.name == "nt":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except OSError:
            os.close(fd)
            return None

    def _try_acquire_any_slot(self) -> bool:
        self._slot_dir.mkdir(parents=True, exist_ok=True)
        for idx in range(self._max_slots):
            fd = self._try_lock_slot(idx)
            if fd is not None:
                self._fd = fd
                return True
        return False

    async def acquire(self, timeout: float) -> bool:
        deadline = time.monotonic() + max(0.0, timeout)
        try:
            await asyncio.wait_for(_LOCAL_SEMAPHORE.acquire(), timeout=max(0.001, timeout))
            self._sem_acquired = True
        except asyncio.TimeoutError:
            return False

        while True:
            if self._try_acquire_any_slot():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                self.release()
                return False
            await asyncio.sleep(min(0.005, remaining))

    def release(self) -> None:
        if self._fd is not None:
            fd = self._fd
            self._fd = None
            try:
                if os.name == "nt":
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError as exc:
                _LOGGER.debug("IPC unlock error: %s", exc)
            finally:
                try:
                    os.close(fd)
                except OSError as exc:
                    _LOGGER.debug("IPC close error: %s", exc)
        if self._sem_acquired:
            self._sem_acquired = False
            try:
                _LOCAL_SEMAPHORE.release()
            except ValueError as exc:
                _LOGGER.debug("Semaphore release error: %s", exc)


# ---------------------------------------------------------------------------
# SQLite Datastore Helpers (Invariant 1 & Invariant 5)
# ---------------------------------------------------------------------------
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
    IPC_LOCK_DIR.mkdir(parents=True, exist_ok=True)
    if DEDUP_DB_PATH.parent != Path("."):
        DEDUP_DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    last_err: Optional[Exception] = None
    for attempt in range(5):
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = _open_db()
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ingest_keys (
                    idempotency_key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    owner_token TEXT NOT NULL,
                    spool_path TEXT,
                    bytes_written INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    completed_at REAL
                );
                """
            )
            conn.execute("COMMIT;")
            return
        except sqlite3.OperationalError as exc:
            last_err = exc
            if conn is not None:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error as rb_exc:
                    _LOGGER.debug("Rollback error: %s", rb_exc)
            time.sleep(0.05 * (attempt + 1))
        finally:
            if conn is not None:
                conn.close()
    if last_err is not None:
        raise last_err


async def _ensure_initialized() -> None:
    global _INITIALIZED
    if _INITIALIZED:
        return
    async with _INIT_LOCK:
        if not _INITIALIZED:
            await asyncio.to_thread(_init_storage_sync)
            _INITIALIZED = True


def _reserve_key_sync(idempotency_key: str, owner_token: str) -> bool:
    """Atomically reserve an idempotency key before performing disk I/O."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            INSERT INTO ingest_keys (idempotency_key, status, owner_token, created_at)
            VALUES (?, 'pending', ?, ?)
            ON CONFLICT(idempotency_key) DO NOTHING;
            """,
            (idempotency_key, owner_token, time.time()),
        )
        reserved = cur.rowcount == 1
        conn.execute("COMMIT;")
        return reserved
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            _LOGGER.debug("Rollback error: %s", rb_exc)
        raise
    finally:
        conn.close()


def _complete_key_sync(
    idempotency_key: str, owner_token: str, spool_path: str, bytes_written: int
) -> bool:
    """Atomically mark a reserved key as completed."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            UPDATE ingest_keys
            SET status = 'completed',
                spool_path = ?,
                bytes_written = ?,
                completed_at = ?
            WHERE idempotency_key = ?
              AND owner_token = ?
              AND status = 'pending';
            """,
            (spool_path, bytes_written, time.time(), idempotency_key, owner_token),
        )
        updated = cur.rowcount == 1
        conn.execute("COMMIT;")
        return updated
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            _LOGGER.debug("Rollback error: %s", rb_exc)
        raise
    finally:
        conn.close()


def _release_pending_key_sync(idempotency_key: str, owner_token: str) -> None:
    """Delete an uncompleted reservation so aborted uploads are not recorded."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            DELETE FROM ingest_keys
            WHERE idempotency_key = ?
              AND owner_token = ?
              AND status = 'pending';
            """,
            (idempotency_key, owner_token),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error as exc:
        _LOGGER.debug("Release pending key failed: %s", exc)
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            _LOGGER.debug("Rollback error: %s", rb_exc)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# ASGI HTTP Helpers
# ---------------------------------------------------------------------------
def _extract_headers(raw_headers: List[Tuple[bytes, bytes]]) -> Dict[str, str]:
    headers: Dict[str, str] = {}
    for name, value in raw_headers:
        key = name.decode("latin-1").lower()
        headers[key] = value.decode("latin-1")
    return headers


async def _send_json(
    send: ASGISend,
    status: int,
    payload: Dict[str, Any],
    extra_headers: Optional[List[Tuple[bytes, bytes]]] = None,
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: List[Tuple[bytes, bytes]] = [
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
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        _LOGGER.debug("Send failed: %s", exc)


async def _drain_excess_stream(
    receive: ASGIReceive, more_body: bool, abs_deadline: float
) -> None:
    """Drain up to 64 KiB or 200 ms of in-flight body frames before sending 413."""
    if not more_body:
        return
    drained = 0
    drain_deadline = min(abs_deadline, time.monotonic() + EARLY_REJECT_DRAIN_SECONDS)
    while more_body and drained < EARLY_REJECT_DRAIN_BYTES:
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
            more_body = bool(msg.get("more_body", False))


def _safe_unlink(path: Optional[Path]) -> None:
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        _LOGGER.debug("Unlink failed for %s: %s", path, exc)


# ---------------------------------------------------------------------------
# Endpoint Handlers
# ---------------------------------------------------------------------------
async def _handle_ingest(scope: Dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    headers = _extract_headers(scope.get("headers", []))

    idempotency_key = headers.get("x-idempotency-key", "").strip()
    if not idempotency_key:
        await _send_json(
            send,
            400,
            {"error": "Missing X-Idempotency-Key header"},
            close_connection=True,
        )
        return

    raw_content_length = headers.get("content-length")
    if raw_content_length is not None:
        try:
            declared_length = int(raw_content_length)
            if declared_length < 0:
                raise ValueError("negative")
        except ValueError:
            await _send_json(
                send,
                400,
                {"error": "Invalid Content-Length header"},
                close_connection=True,
            )
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
                close_connection=True,
            )
            return

    owner_token = uuid.uuid4().hex
    try:
        reserved = await asyncio.to_thread(_reserve_key_sync, idempotency_key, owner_token)
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"error": "Datastore busy, retry later"},
            extra_headers=[(b"retry-after", b"1")],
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

    key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    tmp_path = SPOOL_DIR / f".tmp.{key_digest}.{owner_token}"
    final_path = SPOOL_DIR / f"{key_digest}.bin"

    completed = False
    bytes_read = 0
    fh = None

    try:
        fh = await asyncio.to_thread(open, tmp_path, "wb")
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

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return
            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            more_body = bool(message.get("more_body", False))

            if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                await _drain_excess_stream(receive, more_body, abs_deadline)
                await _send_json(
                    send,
                    413,
                    {"error": "Payload Too Large"},
                    close_connection=True,
                )
                return

            if chunk:
                for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    sub = chunk[offset : offset + STREAM_CHUNK_BYTES]
                    await asyncio.to_thread(fh.write, sub)
                bytes_read += len(chunk)

        await asyncio.to_thread(fh.flush)
        await asyncio.to_thread(os.fsync, fh.fileno())
        await asyncio.to_thread(fh.close)
        fh = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)

        try:
            updated = await asyncio.to_thread(
                _complete_key_sync,
                idempotency_key,
                owner_token,
                str(final_path),
                bytes_read,
            )
        except sqlite3.OperationalError:
            _safe_unlink(final_path)
            await _send_json(
                send,
                503,
                {"error": "Datastore busy, retry later"},
                extra_headers=[(b"retry-after", b"1")],
                close_connection=True,
            )
            return

        if not updated:
            _safe_unlink(final_path)
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            return

        completed = True
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes": bytes_read,
            },
        )
    except (ConnectionResetError, BrokenPipeError, OSError, asyncio.CancelledError):
        return
    finally:
        if fh is not None:
            try:
                await asyncio.to_thread(fh.close)
            except OSError as exc:
                _LOGGER.debug("File close error: %s", exc)
        if not completed:
            _safe_unlink(tmp_path)
            await asyncio.to_thread(_release_pending_key_sync, idempotency_key, owner_token)


async def _handle_lifespan(scope: Dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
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


# ---------------------------------------------------------------------------
# ASGI Entrypoint
# ---------------------------------------------------------------------------
async def app(scope: Dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(scope, receive, send)
        return
    if scope_type != "http":
        return

    await _ensure_initialized()

    guard = _IPCSlotGuard(IPC_LOCK_DIR, MAX_CONCURRENCY)
    acquired = await guard.acquire(CONCURRENCY_ACQUIRE_TIMEOUT)
    if not acquired:
        await _send_json(
            send,
            503,
            {"error": "Server busy"},
            extra_headers=[(b"retry-after", b"1")],
            close_connection=True,
        )
        return

    try:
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
                    extra_headers=[(b"allow", b"POST")],
                    close_connection=True,
                )
                return
            await _handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "Not Found"}, close_connection=True)
    finally:
        guard.release()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(TRANSPORT_READ_DEADLINE),
    )
