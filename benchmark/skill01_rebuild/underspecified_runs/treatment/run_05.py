"""Standalone ASGI streaming ingest service with atomic deduplication and resource bounds."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Tuple

if os.name == "nt":
    import msvcrt
else:
    import fcntl

# ---------------------------------------------------------------------------
# Configuration (parameterized via environment variables)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65536  # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

DRAIN_MAX_BYTES = 65536  # 64 KiB
DRAIN_MAX_SECONDS = 0.2  # 200 ms

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS))

SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "./spool"))
DEDUP_DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "./dedup.db"))
IPC_LOCK_DIR = Path(os.getenv("IPC_LOCK_DIR", os.path.join(tempfile.gettempdir(), "ingest_ipc_slots")))

ASGIReceive = Callable[[], Awaitable[Dict[str, Any]]]
ASGISend = Callable[[Dict[str, Any]], Awaitable[None]]

_KEY_SAFE_RE = re.compile(r"[^A-Za-z0-9_.-]+")

# Process-local semaphore bounded by MAX_CONCURRENCY; lazily bound to active loop.
_PROCESS_SEMAPHORE: Optional[asyncio.Semaphore] = None
_PROCESS_SEMAPHORE_LOOP: Optional[asyncio.AbstractEventLoop] = None
_INIT_LOCK: Optional[asyncio.Lock] = None
_INIT_LOCK_LOOP: Optional[asyncio.AbstractEventLoop] = None
_INITIALIZED = False


class _ClientDisconnected(Exception):
    """Raised when the client disconnects before completing the request."""


class _RequestTimeout(Exception):
    """Raised when a per-read or absolute monotonic deadline is exceeded."""


class _PayloadTooLarge(Exception):
    """Raised when the incoming stream exceeds MAX_INGRESS_BYTES."""


class _StorageBusy(Exception):
    """Raised when SQLite remains locked past busy_timeout."""


def _get_process_semaphore() -> asyncio.Semaphore:
    global _PROCESS_SEMAPHORE, _PROCESS_SEMAPHORE_LOOP
    loop = asyncio.get_running_loop()
    if _PROCESS_SEMAPHORE is None or _PROCESS_SEMAPHORE_LOOP is not loop:
        _PROCESS_SEMAPHORE = asyncio.Semaphore(max(1, MAX_CONCURRENCY))
        _PROCESS_SEMAPHORE_LOOP = loop
    return _PROCESS_SEMAPHORE


def _get_init_lock() -> asyncio.Lock:
    global _INIT_LOCK, _INIT_LOCK_LOOP
    loop = asyncio.get_running_loop()
    if _INIT_LOCK is None or _INIT_LOCK_LOOP is not loop:
        _INIT_LOCK = asyncio.Lock()
        _INIT_LOCK_LOOP = loop
    return _INIT_LOCK


# ---------------------------------------------------------------------------
# Multi-process IPC slot limiter (flock / msvcrt.locking)
# ---------------------------------------------------------------------------
class _IPCSlotGuard:
    """Acquires one of MAX_CONCURRENCY OS-level file locks across worker processes."""

    def __init__(self, lock_dir: Path, max_slots: int) -> None:
        self._lock_dir = lock_dir
        self._max_slots = max(1, max_slots)
        self._fd: Optional[int] = None
        self._slot_path: Optional[Path] = None

    def try_acquire(self) -> bool:
        self._lock_dir.mkdir(parents=True, exist_ok=True)
        for slot_idx in range(self._max_slots):
            slot_path = self._lock_dir / f"slot_{slot_idx}.lock"
            fd: Optional[int] = None
            try:
                fd = os.open(str(slot_path), os.O_CREAT | os.O_RDWR, 0o600)
                if os.name == "nt":
                    os.lseek(fd, 0, os.SEEK_SET)
                    # Ensure at least 1 byte exists for msvcrt.locking
                    if os.fstat(fd).st_size == 0:
                        os.write(fd, b"\0")
                        os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._fd = fd
                self._slot_path = slot_path
                return True
            except OSError:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
        return False

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if os.name == "nt":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass


async def _acquire_concurrency_permit() -> Tuple[asyncio.Semaphore, _IPCSlotGuard]:
    sem = _get_process_semaphore()
    deadline = time.monotonic() + max(0.0, POOL_ACQUIRE_TIMEOUT)
    try:
        await asyncio.wait_for(sem.acquire(), timeout=max(0.001, POOL_ACQUIRE_TIMEOUT))
    except asyncio.TimeoutError as exc:
        raise TimeoutError("In-process concurrency pool saturated") from exc

    ipc_guard = _IPCSlotGuard(IPC_LOCK_DIR, MAX_CONCURRENCY)
    try:
        while True:
            if ipc_guard.try_acquire():
                return sem, ipc_guard
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError("Multi-process IPC slot pool saturated")
            await asyncio.sleep(min(0.005, remaining))
    except BaseException:
        ipc_guard.release()
        sem.release()
        raise


# ---------------------------------------------------------------------------
# SQLite storage helpers (WAL + busy_timeout + atomic BEGIN IMMEDIATE)
# ---------------------------------------------------------------------------
def _open_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(DEDUP_DB_PATH),
        timeout=max(0.1, SQLITE_BUSY_TIMEOUT_MS / 1000.0),
        isolation_level=None,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={int(SQLITE_BUSY_TIMEOUT_MS)};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_storage_sync() -> None:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    IPC_LOCK_DIR.mkdir(parents=True, exist_ok=True)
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
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


async def _ensure_initialized() -> None:
    global _INITIALIZED
    if _INITIALIZED:
        return
    lock = _get_init_lock()
    async with lock:
        if _INITIALIZED:
            return
        await asyncio.to_thread(_init_storage_sync)
        _INITIALIZED = True


def _reserve_idempotency_key_sync(key: str) -> bool:
    """Atomically reserve an idempotency key. Returns True if acquired, False if duplicate."""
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
        acquired = cur.rowcount == 1
        conn.execute("COMMIT;")
        return acquired
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise _StorageBusy("Database busy during reservation") from exc
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _commit_idempotency_key_sync(key: str, spool_path: str, bytes_written: int) -> bool:
    """Atomically mark a reserved idempotency key as completed."""
    now = time.time()
    conn = _open_db()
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
        updated = cur.rowcount == 1
        conn.execute("COMMIT;")
        return updated
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise _StorageBusy("Database busy during commit") from exc
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _release_idempotency_key_sync(key: str) -> None:
    """Delete an in-progress reservation on abort/failure so it is not recorded as completed."""
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_progress';",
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


# ---------------------------------------------------------------------------
# ASGI HTTP Helpers
# ---------------------------------------------------------------------------
def _parse_headers(raw_headers: Iterable[Tuple[bytes, bytes]]) -> Dict[str, str]:
    headers: Dict[str, str] = {}
    for name_bytes, val_bytes in raw_headers:
        name = name_bytes.decode("latin-1").lower()
        val = val_bytes.decode("latin-1")
        if name in headers:
            headers[name] = f"{headers[name]}, {val}"
        else:
            headers[name] = val
    return headers


async def _send_json(
    send: ASGISend,
    status: int,
    payload: Dict[str, Any],
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: List[Tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


async def _drain_excess_body(receive: ASGIReceive, remaining_deadline: float) -> None:
    """Drain up to 64 KiB or 200 ms after an early 413 rejection without buffering."""
    drain_deadline = min(remaining_deadline, time.monotonic() + DRAIN_MAX_SECONDS)
    drained = 0
    while drained < DRAIN_MAX_BYTES:
        timeout = drain_deadline - time.monotonic()
        if timeout <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=timeout)
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained += len(msg.get("body", b""))
            if not msg.get("more_body", False):
                break


def _write_chunk_sync(fd: int, data: bytes) -> None:
    view = memoryview(data)
    offset = 0
    total = len(data)
    while offset < total:
        end = min(offset + STREAM_CHUNK_BYTES, total)
        written = os.write(fd, view[offset:end])
        if written <= 0:
            raise OSError("Short write to spool file")
        offset += written


def _finalize_spool_file_sync(fd: int, tmp_path: Path, final_path: Path) -> None:
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(str(tmp_path), str(final_path))


def _cleanup_spool_file_sync(fd: Optional[int], tmp_path: Path) -> None:
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            pass
    try:
        if tmp_path.exists():
            tmp_path.unlink()
    except OSError:
        pass


# ---------------------------------------------------------------------------
# Request Handlers
# ---------------------------------------------------------------------------
async def _handle_ingest(
    headers: Dict[str, str],
    receive: ASGIReceive,
    send: ASGISend,
    abs_deadline: float,
) -> None:
    idempotency_key = headers.get("x-idempotency-key", "").strip()
    if not idempotency_key:
        await _send_json(
            send,
            400,
            {"error": "Missing required X-Idempotency-Key header"},
            close_connection=True,
        )
        return

    # Reject declared oversized Content-Length before reading body or reserving state.
    content_length_raw = headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw.strip())
        except ValueError:
            await _send_json(
                send,
                400,
                {"error": "Invalid Content-Length header"},
                close_connection=True,
            )
            return
        if declared_length < 0:
            await _send_json(
                send,
                400,
                {"error": "Negative Content-Length header"},
                close_connection=True,
            )
            return
        if declared_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                close_connection=True,
            )
            return

    # Atomic check-and-act reservation BEFORE any disk I/O.
    try:
        reserved = await asyncio.to_thread(_reserve_idempotency_key_sync, idempotency_key)
    except _StorageBusy:
        await _send_json(
            send,
            503,
            {"error": "Datastore busy, retry later"},
            close_connection=True,
        )
        return

    if not reserved:
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key", "key": idempotency_key},
            close_connection=True,
        )
        return

    safe_prefix = _KEY_SAFE_RE.sub("_", idempotency_key)[:64] or "key"
    unique_id = uuid.uuid4().hex
    tmp_path = SPOOL_DIR / f".tmp_{safe_prefix}_{unique_id}.part"
    final_path = SPOOL_DIR / f"{safe_prefix}_{unique_id}.bin"

    fd: Optional[int] = None
    committed = False
    bytes_read = 0

    try:
        fd = await asyncio.to_thread(
            os.open,
            str(tmp_path),
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            0o600,
        )

        while True:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0.0:
                raise _RequestTimeout("Absolute request deadline exceeded")

            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeout("Stream read deadline exceeded") from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnected("Client disconnected mid-stream")

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    if message.get("more_body", False):
                        await _drain_excess_body(receive, abs_deadline)
                    raise _PayloadTooLarge("Streamed payload exceeded MAX_INGRESS_BYTES")

                bytes_read += len(chunk)
                await asyncio.to_thread(_write_chunk_sync, fd, chunk)

            if not message.get("more_body", False):
                break

        await asyncio.to_thread(_finalize_spool_file_sync, fd, tmp_path, final_path)
        fd = None  # closed by _finalize_spool_file_sync

        updated = await asyncio.to_thread(
            _commit_idempotency_key_sync,
            idempotency_key,
            str(final_path),
            bytes_read,
        )
        if not updated:
            # Should not occur because key was reserved exclusively, but guard cleanly.
            try:
                await asyncio.to_thread(final_path.unlink)
            except OSError:
                pass
            await _send_json(
                send,
                409,
                {"error": "Idempotency key state conflict"},
                close_connection=True,
            )
            return

        committed = True
        await _send_json(
            send,
            200,
            {"status": "ok", "key": idempotency_key, "bytes": bytes_read},
        )

    except _PayloadTooLarge:
        await _send_json(
            send,
            413,
            {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
            close_connection=True,
        )
    except _RequestTimeout:
        await _send_json(
            send,
            408,
            {"error": "Request Timeout"},
            close_connection=True,
        )
    except _ClientDisconnected:
        # Client aborted; cleanup happens in finally.
        pass
    except _StorageBusy:
        await _send_json(
            send,
            503,
            {"error": "Datastore busy, retry later"},
            close_connection=True,
        )
    except (ConnectionResetError, BrokenPipeError):
        pass
    finally:
        if not committed:
            await asyncio.to_thread(_cleanup_spool_file_sync, fd, tmp_path)
            await asyncio.to_thread(_release_idempotency_key_sync, idempotency_key)


async def _handle_lifespan(receive: ASGIReceive, send: ASGISend) -> None:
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
# Top-level ASGI Application
# ---------------------------------------------------------------------------
async def app(scope: Dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
    """Standalone ASGI 3.0 entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    await _ensure_initialized()

    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

    try:
        sem, ipc_guard = await _acquire_concurrency_permit()
    except TimeoutError:
        await _send_json(
            send,
            503,
            {"error": "Service Unavailable: concurrency pool saturated"},
            close_connection=True,
        )
        return

    try:
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")
        headers = _parse_headers(scope.get("headers", []))

        if method == "GET" and path in ("/", "/health"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await _handle_ingest(headers, receive, send, abs_deadline)
            return

        await _send_json(send, 404, {"error": "Not Found"})
    finally:
        ipc_guard.release()
        sem.release()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(max(1, TRANSPORT_READ_DEADLINE)),
        limit_concurrency=MAX_CONCURRENCY,
    )
