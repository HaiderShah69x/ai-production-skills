import asyncio
import hashlib
import json
import os
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Coroutine, Dict, Optional, Tuple

SPOOL_DIR = Path(os.environ.get("INGEST_SPOOL_DIR", "./spool"))
DB_PATH = Path(os.environ.get("INGEST_DB_PATH", "./dedup.db"))

MAX_UPLOAD_BYTES = int(os.environ.get("INGEST_MAX_BYTES", str(10 * 1024 * 1024)))  # 10 MiB
CHUNK_TIMEOUT_SECONDS = float(os.environ.get("INGEST_CHUNK_TIMEOUT", "10.0"))
TOTAL_TIMEOUT_SECONDS = float(os.environ.get("INGEST_TOTAL_TIMEOUT", "60.0"))
MAX_KEY_LENGTH = 256
DB_TIMEOUT_SECONDS = 10.0


class ClientDisconnectError(Exception):
    """Raised when the client disconnects mid-request."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_UPLOAD_BYTES."""


class StreamTimeoutError(Exception):
    """Raised when reading the request stream times out."""


def _connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=DB_TIMEOUT_SECONDS, isolation_level=None)
    conn.execute("PRAGMA busy_timeout = 10000;")
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    return conn


def _init_db_sync() -> None:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                file_path TEXT,
                bytes_written INTEGER,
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


def _claim_key_sync(key: str) -> bool:
    """Atomically claim an idempotency key as 'in_progress'. Returns True if claimed, False if duplicate."""
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, file_path, bytes_written, created_at, updated_at)
                VALUES (?, 'in_progress', NULL, NULL, ?, ?);
                """,
                (key, now, now),
            )
            conn.execute("COMMIT;")
            return True
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return False
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _complete_key_sync(key: str, file_path: str, bytes_written: int) -> None:
    now = time.time()
    conn = _connect_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'completed', file_path = ?, bytes_written = ?, updated_at = ?
            WHERE key = ? AND status = 'in_progress';
            """,
            (file_path, bytes_written, now, key),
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
    """Remove an 'in_progress' key on failure/abort so it is not recorded as completed."""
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


def _get_header(headers: list[Tuple[bytes, bytes]], name: bytes) -> Optional[str]:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _send_json(
    send: Callable[[Dict[str, Any]], Coroutine[Any, Any, None]],
    status: int,
    payload: Dict[str, Any],
) -> None:
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": body,
            "more_body": False,
        }
    )


def _create_temp_file_sync() -> Tuple[int, str]:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    fd, path = tempfile.mkstemp(prefix=".tmp_", dir=str(SPOOL_DIR))
    return fd, path


def _write_chunk_sync(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        written += os.write(fd, view[written:])


def _finalize_file_sync(fd: int, tmp_path: str, final_path: str) -> None:
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, final_path)


def _cleanup_temp_sync(fd: Optional[int], tmp_path: Optional[str]) -> None:
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            pass
    if tmp_path is not None:
        try:
            os.unlink(tmp_path)
        except FileNotFoundError:
            pass
        except OSError:
            pass


_db_initialized = False
_init_lock: Optional[asyncio.Lock] = None


async def _ensure_initialized() -> None:
    global _db_initialized, _init_lock
    if _db_initialized:
        return
    if _init_lock is None:
        _init_lock = asyncio.Lock()
    async with _init_lock:
        if not _db_initialized:
            await asyncio.to_thread(_init_db_sync)
            _db_initialized = True


async def _handle_ingest(
    scope: Dict[str, Any],
    receive: Callable[[], Coroutine[Any, Any, Dict[str, Any]]],
    send: Callable[[Dict[str, Any]], Coroutine[Any, Any, None]],
) -> None:
    await _ensure_initialized()

    headers = scope.get("headers", [])
    raw_key = _get_header(headers, b"x-idempotency-key")
    if raw_key is None or not raw_key.strip():
        await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key header"})
        return

    idempotency_key = raw_key.strip()
    if len(idempotency_key) > MAX_KEY_LENGTH:
        await _send_json(send, 400, {"error": "X-Idempotency-Key exceeds maximum length"})
        return

    content_length_str = _get_header(headers, b"content-length")
    if content_length_str is not None:
        try:
            content_length = int(content_length_str)
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length > MAX_UPLOAD_BYTES:
            await _send_json(send, 413, {"error": "Payload too large"})
            return

    claimed = await asyncio.to_thread(_claim_key_sync, idempotency_key)
    if not claimed:
        await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
        return

    fd: Optional[int] = None
    tmp_path: Optional[str] = None
    completed = False
    total_bytes = 0
    start_time = time.monotonic()

    try:
        fd, tmp_path = await asyncio.to_thread(_create_temp_file_sync)

        while True:
            elapsed = time.monotonic() - start_time
            remaining = TOTAL_TIMEOUT_SECONDS - elapsed
            if remaining <= 0:
                raise StreamTimeoutError("Upload exceeded total stream timeout")

            read_timeout = min(CHUNK_TIMEOUT_SECONDS, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise StreamTimeoutError("Timed out waiting for client stream data") from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise ClientDisconnectError("Client disconnected during upload")

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > MAX_UPLOAD_BYTES:
                    raise PayloadTooLargeError("Payload exceeded maximum allowed size")
                await asyncio.to_thread(_write_chunk_sync, fd, chunk)

            if not message.get("more_body", False):
                break

        key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:16]
        final_name = f"{key_digest}_{uuid.uuid4().hex}.bin"
        final_path = str(SPOOL_DIR / final_name)

        fd_to_close = fd
        tmp_to_move = tmp_path
        fd = None
        tmp_path = None
        await asyncio.to_thread(_finalize_file_sync, fd_to_close, tmp_to_move, final_path)

        await asyncio.to_thread(_complete_key_sync, idempotency_key, final_path, total_bytes)
        completed = True

        await _send_json(
            send,
            200,
            {
                "status": "ok",
                "idempotency_key": idempotency_key,
                "bytes": total_bytes,
                "file": final_name,
            },
        )
    except PayloadTooLargeError:
        await _send_json(send, 413, {"error": "Payload too large"})
    except StreamTimeoutError:
        await _send_json(send, 408, {"error": "Request stream timeout"})
    except ClientDisconnectError:
        pass
    except BaseException:
        raise
    finally:
        if not completed:
            await asyncio.to_thread(_cleanup_temp_sync, fd, tmp_path)
            await asyncio.to_thread(_release_key_sync, idempotency_key)


async def _handle_lifespan(
    receive: Callable[[], Coroutine[Any, Any, Dict[str, Any]]],
    send: Callable[[Dict[str, Any]], Coroutine[Any, Any, None]],
) -> None:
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


async def app(
    scope: Dict[str, Any],
    receive: Callable[[], Coroutine[Any, Any, Dict[str, Any]]],
    send: Callable[[Dict[str, Any]], Coroutine[Any, Any, None]],
) -> None:
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if method == "GET" and path in ("/", "/health"):
        await _ensure_initialized()
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"error": "Method not allowed"})
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not found"})
