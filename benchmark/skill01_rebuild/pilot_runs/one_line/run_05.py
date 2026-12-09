"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Awaitable, Callable
import uuid

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(64 * 1024)))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "5.0"))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "128"))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", "2048"))
DRAIN_MAX_BYTES = 64 * 1024
DRAIN_MAX_SECONDS = 0.2


@dataclass
class ServiceConfig:
    """Runtime configuration for database and spool directory."""

    db_path: str = os.getenv("INGEST_DB_PATH", "dedup.db")
    spool_dir: str = os.getenv("INGEST_SPOOL_DIR", "./spool")
    initialized: bool = False


_CONFIG = ServiceConfig()
_SEMAPHORES: dict[int, asyncio.Semaphore] = {}


class _ClientDisconnectError(Exception):
    """Raised when the client disconnects mid-stream."""


class _RequestTimeoutError(Exception):
    """Raised when a request exceeds its monotonic deadline."""


class _PayloadTooLargeError(Exception):
    """Raised when payload exceeds MAX_INGRESS_BYTES."""


def _get_semaphore() -> asyncio.Semaphore:
    """Return an asyncio.Semaphore bound to the current running loop."""
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    sem = _SEMAPHORES.get(loop_id)
    if sem is None:
        sem = asyncio.Semaphore(MAX_CONCURRENCY)
        _SEMAPHORES[loop_id] = sem
    return sem


def _init_storage_sync(db_path: str, spool_dir: str) -> None:
    """Ensure spool directory and WAL-mode SQLite schema exist."""
    Path(spool_dir).mkdir(parents=True, exist_ok=True)
    db_parent = Path(db_path).parent
    if str(db_parent) not in ("", "."):
        db_parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA synchronous=FULL;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                spool_file TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
    finally:
        conn.close()


def _ensure_initialized_sync() -> None:
    """Lazily initialize storage if lifespan startup was not invoked."""
    if not _CONFIG.initialized:
        _init_storage_sync(_CONFIG.db_path, _CONFIG.spool_dir)
        _CONFIG.initialized = True


def _check_idempotency_exists_sync(db_path: str, key: str) -> bool:
    """Fast-path read check for already committed idempotency key."""
    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        cur = conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (key,),
        )
        return cur.fetchone() is not None
    finally:
        conn.close()


def _commit_ingest_sync(
    db_path: str,
    key: str,
    tmp_path: str,
    final_path: str,
    size_bytes: int,
) -> bool:
    """Atomically claim idempotency key and promote temp spool file.

    Returns True if committed, False if key already existed (409 Conflict).
    """
    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                VALUES (?, ?, ?, ?);
                """,
                (key, final_path, size_bytes, time.time()),
            )
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return False

        os.replace(tmp_path, final_path)
        conn.execute("COMMIT;")
        return True
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _write_all_sync(fd: int, data: bytes) -> None:
    """Write all bytes of data to file descriptor without extra heap copies."""
    view = memoryview(data)
    written = 0
    total = len(view)
    while written < total:
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("Short write to spool file")
        written += n


def _fsync_and_close_sync(fd: int) -> None:
    """Flush OS buffers and close file descriptor."""
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _safe_unlink(path: str | None) -> None:
    """Remove a file if it exists, ignoring missing-file errors."""
    if path is None:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
) -> None:
    """Send an ASGI JSON HTTP response."""
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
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


def _extract_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    """Extract the first matching case-insensitive HTTP header as latin-1 string."""
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _drain_after_413(
    receive: Callable[[], Awaitable[dict[str, Any]]],
    more_body: bool,
) -> None:
    """Drain bounded in-flight bytes after 413 so client receives the response cleanly."""
    if not more_body:
        return
    drained = 0
    drain_deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while more_body and drained < DRAIN_MAX_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, Exception):
            break
        if msg.get("type") == "http.disconnect":
            break
        chunk = msg.get("body", b"")
        drained += len(chunk)
        more_body = bool(msg.get("more_body", False))


async def _handle_ingest(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """Handle POST /api/v1/ingest with bounded streaming, timeout, and idempotency."""
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    idempotency_key = _extract_header(headers, b"x-idempotency-key")
    if idempotency_key is None or not idempotency_key.strip():
        await _send_json(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
            close_connection=True,
        )
        return
    idempotency_key = idempotency_key.strip()

    content_length_raw = _extract_header(headers, b"content-length")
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
                {"error": "Payload Too Large"},
                close_connection=True,
            )
            return

    await asyncio.to_thread(_ensure_initialized_sync)

    try:
        already_exists = await asyncio.to_thread(
            _check_idempotency_exists_sync,
            _CONFIG.db_path,
            idempotency_key,
        )
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"error": "Database busy"},
            close_connection=True,
        )
        return

    if already_exists:
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key"},
            close_connection=True,
        )
        return

    req_id = uuid.uuid4().hex
    tmp_path = os.path.join(_CONFIG.spool_dir, f".tmp_{req_id}.part")
    final_path = os.path.join(_CONFIG.spool_dir, f"{req_id}.bin")

    fd: int | None = None
    bytes_read = 0
    more_body = True
    response_sent = False

    try:
        fd = await asyncio.to_thread(
            os.open,
            tmp_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600,
        )

        while more_body:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise _RequestTimeoutError()

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeoutError() from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnectError()
            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            more_body = bool(message.get("more_body", False))

            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    raise _PayloadTooLargeError()
                await asyncio.to_thread(_write_all_sync, fd, chunk)
            del chunk

        if time.monotonic() > deadline:
            raise _RequestTimeoutError()

        await asyncio.to_thread(_fsync_and_close_sync, fd)
        fd = None

        committed = await asyncio.to_thread(
            _commit_ingest_sync,
            _CONFIG.db_path,
            idempotency_key,
            tmp_path,
            final_path,
            bytes_read,
        )
        if not committed:
            await asyncio.to_thread(_safe_unlink, tmp_path)
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            response_sent = True
            return

        tmp_path = None  # Promoted to final_path
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "size_bytes": bytes_read,
            },
        )
        response_sent = True

    except _PayloadTooLargeError:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
        await asyncio.to_thread(_safe_unlink, tmp_path)
        tmp_path = None
        await _drain_after_413(receive, more_body)
        if not response_sent:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
                close_connection=True,
            )
            response_sent = True

    except _RequestTimeoutError:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
        await asyncio.to_thread(_safe_unlink, tmp_path)
        tmp_path = None
        if not response_sent:
            try:
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                response_sent = True
            except OSError:
                pass

    except _ClientDisconnectError:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
        await asyncio.to_thread(_safe_unlink, tmp_path)
        tmp_path = None

    except sqlite3.OperationalError:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
        await asyncio.to_thread(_safe_unlink, tmp_path)
        tmp_path = None
        if not response_sent:
            await _send_json(
                send,
                503,
                {"error": "Database busy"},
                close_connection=True,
            )
            response_sent = True

    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
            fd = None
        if tmp_path is not None:
            await asyncio.to_thread(_safe_unlink, tmp_path)


async def _handle_lifespan(
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """Handle ASGI lifespan startup and shutdown events."""
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(
                    _init_storage_sync,
                    _CONFIG.db_path,
                    _CONFIG.spool_dir,
                )
                _CONFIG.initialized = True
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send(
                    {
                        "type": "lifespan.startup.failed",
                        "message": str(exc),
                    }
                )
                return
        elif msg_type == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return


async def app(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """Standalone ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    method = scope.get("method", "").upper()
    path = scope.get("path", "")

    if method == "GET" and path in ("/health", "/"):
        await asyncio.to_thread(_ensure_initialized_sync)
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(
                send,
                405,
                {"error": "Method Not Allowed"},
                close_connection=True,
            )
            return

        sem = _get_semaphore()
        acquired = False
        try:
            await asyncio.wait_for(sem.acquire(), timeout=0.05)
            acquired = True
        except asyncio.TimeoutError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable"},
                close_connection=True,
            )
            return

        try:
            await _handle_ingest(scope, receive, send)
        finally:
            if acquired:
                sem.release()
        return

    await _send_json(send, 404, {"error": "Not Found"})


def _build_bounded_http_protocol() -> type[asyncio.Protocol]:
    """Create a uvicorn H11Protocol subclass enforcing header-read deadlines."""
    from uvicorn.protocols.http.h11_impl import H11Protocol

    class BoundedH11Protocol(H11Protocol):
        def connection_made(self, transport: asyncio.Transport) -> None:
            super().connection_made(transport)
            self._header_timer: asyncio.TimerHandle | None = self.loop.call_later(
                ABSOLUTE_REQUEST_DEADLINE,
                self._on_header_timeout,
            )

        def _on_header_timeout(self) -> None:
            self._header_timer = None
            if getattr(self, "cycle", None) is None and not self.transport.is_closing():
                try:
                    self.transport.write(
                        b"HTTP/1.1 408 Request Timeout\r\n"
                        b"Content-Type: application/json\r\n"
                        b"Content-Length: 27\r\n"
                        b"Connection: close\r\n\r\n"
                        b'{"error":"Request Timeout"}'
                    )
                except OSError:
                    pass
                self.transport.close()

        def handle_events(self) -> None:
            super().handle_events()
            if getattr(self, "cycle", None) is not None and self._header_timer is not None:
                self._header_timer.cancel()
                self._header_timer = None

        def connection_lost(self, exc: Exception | None) -> None:
            if getattr(self, "_header_timer", None) is not None:
                self._header_timer.cancel()
                self._header_timer = None
            super().connection_lost(exc)

    return BoundedH11Protocol


def main() -> None:
    """CLI entrypoint for running the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup DB")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    args = parser.parse_args()

    _CONFIG.db_path = args.db
    _CONFIG.spool_dir = args.spool_dir
    _CONFIG.initialized = False
    _init_storage_sync(_CONFIG.db_path, _CONFIG.spool_dir)
    _CONFIG.initialized = True

    import uvicorn

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=args.port,
        http=_build_bounded_http_protocol(),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=5,
        log_level="warning",
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
