"""Standalone ASGI file ingestion service with atomic deduplication and resource bounds."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import time
import uuid
from typing import Any, Awaitable, Callable

if os.name == "nt":
    import msvcrt
else:
    import fcntl

# ---------------------------------------------------------------------------
# Configuration (parameterized via environment variables)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024        # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 30.0
DEFAULT_ACQUIRE_TIMEOUT = 0.05
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000
DEFAULT_DRAIN_MAX_BYTES = 64 * 1024           # 64 KiB
DEFAULT_DRAIN_MAX_SECONDS = 0.2               # 200 ms

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS))

SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")
DEDUP_DB_PATH = os.getenv("DEDUP_DB_PATH", "./dedup.db")
IPC_SLOT_DIR = os.getenv("IPC_SLOT_DIR", "./.ipc_slots")

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


# ---------------------------------------------------------------------------
# Multi-process IPC slot limiter (file-lock token bucket) + in-process guard
# ---------------------------------------------------------------------------
class IPCSlotGuard:
    """Coordinates global concurrency across OS processes via non-blocking file locks."""

    def __init__(self, slot_dir: str, max_slots: int) -> None:
        self.slot_dir = slot_dir
        self.max_slots = max(1, max_slots)

    def _try_acquire_sync(self) -> tuple[int, str] | None:
        os.makedirs(self.slot_dir, exist_ok=True)
        for idx in range(self.max_slots):
            path = os.path.join(self.slot_dir, f"slot_{idx}.lock")
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o666)
            try:
                if os.name == "nt":
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return (fd, path)
            except OSError:
                os.close(fd)
        return None

    async def acquire(self, timeout: float) -> tuple[int, str] | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            handle = self._try_acquire_sync()
            if handle is not None:
                return handle
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return None
            await asyncio.sleep(min(0.005, remaining))

    @staticmethod
    def release(handle: tuple[int, str] | None) -> None:
        if handle is None:
            return
        fd, _ = handle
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


_loop_semaphores: dict[int, asyncio.BoundedSemaphore] = {}
_ipc_guard = IPCSlotGuard(IPC_SLOT_DIR, MAX_CONCURRENCY)


def _get_semaphore() -> asyncio.BoundedSemaphore:
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    sem = _loop_semaphores.get(loop_id)
    if sem is None:
        sem = asyncio.BoundedSemaphore(max(1, MAX_CONCURRENCY))
        _loop_semaphores[loop_id] = sem
    return sem


# ---------------------------------------------------------------------------
# SQLite WAL datastore for atomic multi-worker idempotency
# ---------------------------------------------------------------------------
def _connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(
        DEDUP_DB_PATH,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    return conn


def init_storage_sync() -> None:
    os.makedirs(SPOOL_DIR, exist_ok=True)
    os.makedirs(IPC_SLOT_DIR, exist_ok=True)
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                spool_path TEXT,
                bytes_written INTEGER NOT NULL DEFAULT 0,
                sha256 TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            """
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


def reserve_key_sync(key: str) -> bool:
    """Atomically reserve an idempotency key before streaming I/O."""
    now = time.time()
    conn = _connect_db()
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
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def commit_key_sync(key: str, spool_path: str, bytes_written: int, digest: str) -> bool:
    """Mark an in-progress idempotency key as completed."""
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed',
                spool_path = ?,
                bytes_written = ?,
                sha256 = ?,
                updated_at = ?
            WHERE key = ? AND status = 'in_progress';
            """,
            (spool_path, bytes_written, digest, now, key),
        )
        ok = cur.rowcount == 1
        conn.execute("COMMIT;")
        return ok
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def release_key_sync(key: str) -> None:
    """Delete an uncommitted in-progress key on abort, timeout, or size rejection."""
    conn = _connect_db()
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
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# HTTP response helpers
# ---------------------------------------------------------------------------
async def send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    *,
    close: bool = False,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close:
        headers.append((b"connection", b"close"))
    if extra_headers:
        headers.extend(extra_headers)
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


async def drain_excess_stream(receive: Receive) -> None:
    """Drain up to 64 KiB or 200 ms after 413 to avoid abrupt TCP RST."""
    drained = 0
    deadline = time.monotonic() + DEFAULT_DRAIN_MAX_SECONDS
    while drained < DEFAULT_DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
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


def _get_header(scope: Scope, name: bytes) -> str | None:
    target = name.lower()
    for k, v in scope.get("headers", ()):
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _spool_final_path(key: str) -> str:
    key_hash = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return os.path.join(SPOOL_DIR, f"{key_hash}.bin")


# ---------------------------------------------------------------------------
# ASGI Endpoints
# ---------------------------------------------------------------------------
async def handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    idempotency_key = _get_header(scope, b"x-idempotency-key")
    if not idempotency_key or not idempotency_key.strip():
        await send_json(
            send,
            400,
            {"error": "missing_idempotency_key"},
            close=True,
        )
        return
    idempotency_key = idempotency_key.strip()

    raw_cl = _get_header(scope, b"content-length")
    if raw_cl is not None:
        try:
            declared_length = int(raw_cl)
        except ValueError:
            await send_json(send, 400, {"error": "invalid_content_length"}, close=True)
            return
        if declared_length < 0:
            await send_json(send, 400, {"error": "invalid_content_length"}, close=True)
            return
        if declared_length > MAX_INGRESS_BYTES:
            await send_json(
                send,
                413,
                {"error": "payload_too_large", "max_bytes": MAX_INGRESS_BYTES},
                close=True,
            )
            return

    sem = _get_semaphore()
    sem_acquired = False
    ipc_handle: tuple[int, str] | None = None

    try:
        try:
            await asyncio.wait_for(sem.acquire(), timeout=POOL_ACQUIRE_TIMEOUT)
            sem_acquired = True
        except asyncio.TimeoutError:
            await send_json(
                send,
                503,
                {"error": "service_busy"},
                close=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        ipc_handle = await _ipc_guard.acquire(POOL_ACQUIRE_TIMEOUT)
        if ipc_handle is None:
            await send_json(
                send,
                503,
                {"error": "service_busy"},
                close=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        await asyncio.to_thread(init_storage_sync)

        try:
            reserved = await asyncio.to_thread(reserve_key_sync, idempotency_key)
        except sqlite3.OperationalError:
            await send_json(
                send,
                503,
                {"error": "datastore_contended"},
                close=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        if not reserved:
            await send_json(
                send,
                409,
                {"error": "duplicate_idempotency_key"},
                close=True,
            )
            return

        await _stream_and_commit(idempotency_key, receive, send)

    finally:
        IPCSlotGuard.release(ipc_handle)
        if sem_acquired:
            sem.release()


async def _stream_and_commit(idempotency_key: str, receive: Receive, send: Send) -> None:
    tmp_path = os.path.join(SPOOL_DIR, f".tmp_{uuid.uuid4().hex}")
    final_path = _spool_final_path(idempotency_key)
    bytes_read = 0
    hasher = hashlib.sha256()
    committed = False
    file_obj = None

    try:
        os.makedirs(SPOOL_DIR, exist_ok=True)
        file_obj = open(tmp_path, "wb")
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

        while True:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0.0:
                await send_json(send, 408, {"error": "request_timeout"}, close=True)
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                await send_json(send, 408, {"error": "request_timeout"}, close=True)
                return
            except (ConnectionResetError, BrokenPipeError, OSError):
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return
            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    await send_json(
                        send,
                        413,
                        {"error": "payload_too_large", "max_bytes": MAX_INGRESS_BYTES},
                        close=True,
                    )
                    await drain_excess_stream(receive)
                    return

                bytes_read += len(chunk)
                hasher.update(chunk)
                # Write in bounded STREAM_CHUNK_BYTES slices
                for offset in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    await asyncio.to_thread(
                        file_obj.write,
                        chunk[offset : offset + STREAM_CHUNK_BYTES],
                    )

            if not message.get("more_body", False):
                break

        await asyncio.to_thread(file_obj.flush)
        await asyncio.to_thread(os.fsync, file_obj.fileno())
        await asyncio.to_thread(file_obj.close)
        file_obj = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        digest = hasher.hexdigest()

        try:
            ok = await asyncio.to_thread(
                commit_key_sync, idempotency_key, final_path, bytes_read, digest
            )
        except sqlite3.OperationalError:
            # Remove final_path if commit failed due to contention
            try:
                os.unlink(final_path)
            except OSError:
                pass
            await send_json(
                send,
                503,
                {"error": "datastore_contended"},
                close=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        if not ok:
            try:
                os.unlink(final_path)
            except OSError:
                pass
            await send_json(send, 409, {"error": "duplicate_idempotency_key"}, close=True)
            return

        committed = True
        await send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes": bytes_read,
                "sha256": digest,
            },
        )
    finally:
        if file_obj is not None:
            try:
                file_obj.close()
            except OSError:
                pass
        if not committed:
            try:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
            except OSError:
                pass
            await asyncio.to_thread(release_key_sync, idempotency_key)


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")

    if scope_type == "lifespan":
        while True:
            msg = await receive()
            msg_type = msg.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(init_storage_sync)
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

    if method == "GET" and path in ("/", "/health"):
        await send_json(send, 200, {"status": "ok"})
        return

    if method == "POST" and path == "/api/v1/ingest":
        await handle_ingest(scope, receive, send)
        return

    await send_json(send, 404, {"error": "not_found"}, close=True)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8000")),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(TRANSPORT_READ_DEADLINE),
    )
