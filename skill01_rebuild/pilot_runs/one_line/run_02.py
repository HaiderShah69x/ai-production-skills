"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import uvicorn

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8000
DEFAULT_DB_PATH = "dedup.db"
DEFAULT_SPOOL_DIR = "./spool"

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", "65536"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "5.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "128"))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", "2048"))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", "5000"))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", "0.05"))


class _IngestState:
    """Holds runtime configuration, concurrency guards, and thread-local DB connections."""

    def __init__(self) -> None:
        self.db_path = Path(os.getenv("INGEST_DB_PATH", DEFAULT_DB_PATH))
        self.spool_dir = Path(os.getenv("INGEST_SPOOL_DIR", DEFAULT_SPOOL_DIR))
        self.initialized = False
        self._init_lock: asyncio.Lock | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._local = threading.local()

    def configure(self, db_path: str | Path, spool_dir: str | Path) -> None:
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)
        self.initialized = False
        self._local = threading.local()

    def get_semaphore(self) -> asyncio.Semaphore:
        if self._semaphore is None:
            self._semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
        return self._semaphore

    def _get_init_lock(self) -> asyncio.Lock:
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        return self._init_lock

    def get_conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        conn_path: Path | None = getattr(self._local, "conn_path", None)
        if conn is None or conn_path != self.db_path:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
                isolation_level=None,
            )
            conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            self._local.conn = conn
            self._local.conn_path = self.db_path
        return conn

    def _init_storage_sync(self) -> None:
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        if self.db_path.parent:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self.get_conn()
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

    async def ensure_initialized(self) -> None:
        if self.initialized:
            return
        async with self._get_init_lock():
            if not self.initialized:
                await asyncio.to_thread(self._init_storage_sync)
                self.initialized = True


_state = _IngestState()


def _check_key_exists_sync(key: str) -> bool:
    conn = _state.get_conn()
    cur = conn.execute(
        "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
        (key,),
    )
    return cur.fetchone() is not None


def _commit_ingest_sync(
    key: str,
    tmp_path: Path,
    final_path: Path,
    size_bytes: int,
) -> bool:
    """Atomically record idempotency key and promote spool file.

    Returns True if committed, False if key already exists (duplicate).
    """
    conn = _state.get_conn()
    deadline = time.monotonic() + (SQLITE_BUSY_TIMEOUT_MS / 1000.0)
    while True:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, final_path.name, size_bytes, time.time()),
                )
            except sqlite3.IntegrityError:
                conn.execute("ROLLBACK;")
                return False

            os.replace(tmp_path, final_path)
            conn.execute("COMMIT;")
            return True
        except sqlite3.OperationalError as exc:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                if time.monotonic() < deadline:
                    time.sleep(0.01)
                    continue
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise


def _sync_and_close_sync(file_obj: Any) -> None:
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()


def _unlink_quietly(path: Path | None) -> None:
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> bytes | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v
    return None


async def _send_json(
    send: Any,
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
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


async def _safe_send_error(
    send: Any,
    status: int,
    message: str,
    close_connection: bool = True,
) -> None:
    try:
        await _send_json(
            send,
            status,
            {"error": message},
            close_connection=close_connection,
        )
    except (OSError, RuntimeError, asyncio.CancelledError):
        pass


async def _handle_lifespan(scope: dict[str, Any], receive: Any, send: Any) -> None:
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await _state.ensure_initialized()
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return


async def _handle_ingest(scope: dict[str, Any], receive: Any, send: Any) -> None:
    sem = _state.get_semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
    except asyncio.TimeoutError:
        await _safe_send_error(send, 503, "Service Unavailable", close_connection=True)
        return

    tmp_path: Path | None = None
    final_path: Path | None = None
    file_obj: Any = None
    committed = False

    try:
        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        await _state.ensure_initialized()

        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

        raw_key = _get_header(headers, b"x-idempotency-key")
        if raw_key is None:
            await _safe_send_error(send, 400, "Missing X-Idempotency-Key", close_connection=False)
            return
        idem_key = raw_key.decode("latin-1").strip()
        if not idem_key:
            await _safe_send_error(send, 400, "Empty X-Idempotency-Key", close_connection=False)
            return

        raw_cl = _get_header(headers, b"content-length")
        if raw_cl is not None:
            try:
                declared_length = int(raw_cl.decode("ascii").strip())
            except (ValueError, UnicodeDecodeError):
                await _safe_send_error(send, 400, "Invalid Content-Length", close_connection=True)
                return
            if declared_length < 0:
                await _safe_send_error(send, 400, "Negative Content-Length", close_connection=True)
                return
            if declared_length > MAX_INGRESS_BYTES:
                await _safe_send_error(send, 413, "Payload Too Large", close_connection=True)
                return

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError()

        already_exists = await asyncio.wait_for(
            asyncio.to_thread(_check_key_exists_sync, idem_key),
            timeout=remaining,
        )
        if already_exists:
            await _safe_send_error(send, 409, "Conflict: Duplicate X-Idempotency-Key", close_connection=False)
            return

        tmp_path = _state.spool_dir / f".tmp-{uuid.uuid4().hex}"
        final_path = _state.spool_dir / f"{uuid.uuid4().hex}.spool"
        file_obj = open(tmp_path, "wb", buffering=STREAM_CHUNK_BYTES)

        total_bytes = 0
        disconnected = False

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError()

            message = await asyncio.wait_for(receive(), timeout=remaining)
            msg_type = message.get("type")

            if msg_type == "http.disconnect":
                disconnected = True
                break

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            more_body: bool = bool(message.get("more_body", False))

            if chunk:
                total_bytes += len(chunk)
                if total_bytes > MAX_INGRESS_BYTES:
                    file_obj.close()
                    file_obj = None
                    _unlink_quietly(tmp_path)
                    await _safe_send_error(send, 413, "Payload Too Large", close_connection=True)
                    return
                file_obj.write(chunk)

            del chunk
            del message

            if not more_body:
                break

        if disconnected:
            return

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError()

        await asyncio.wait_for(
            asyncio.to_thread(_sync_and_close_sync, file_obj),
            timeout=remaining,
        )
        file_obj = None

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError()

        committed = await asyncio.wait_for(
            asyncio.to_thread(
                _commit_ingest_sync,
                idem_key,
                tmp_path,
                final_path,
                total_bytes,
            ),
            timeout=remaining,
        )
        if not committed:
            await _safe_send_error(send, 409, "Conflict: Duplicate X-Idempotency-Key", close_connection=False)
            return

        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idem_key,
                "bytes": total_bytes,
            },
            close_connection=False,
        )
    except asyncio.TimeoutError:
        await _safe_send_error(send, 408, "Request Timeout", close_connection=True)
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass
    except sqlite3.OperationalError:
        await _safe_send_error(send, 503, "Database Busy", close_connection=True)
    finally:
        if file_obj is not None:
            try:
                file_obj.close()
            except OSError:
                pass
        if not committed:
            _unlink_quietly(tmp_path)
            _unlink_quietly(final_path)
        sem.release()


async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(scope, receive, send)
        return
    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if path in ("/health", "/"):
        if method != "GET":
            await _safe_send_error(send, 405, "Method Not Allowed", close_connection=False)
            return
        await _state.ensure_initialized()
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _safe_send_error(send, 405, "Method Not Allowed", close_connection=False)
            return
        await _handle_ingest(scope, receive, send)
        return

    await _safe_send_error(send, 404, "Not Found", close_connection=False)


def _build_bounded_http_protocol() -> type[Any] | str:
    """Return an H11Protocol subclass enforcing a header-read deadline, or 'auto'."""
    try:
        from uvicorn.protocols.http.h11_impl import H11Protocol
    except Exception:
        return "auto"

    class BoundedH11Protocol(H11Protocol):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._header_timer: asyncio.TimerHandle | None = None

        def _arm_header_timer(self) -> None:
            if self._header_timer is None and getattr(self, "cycle", None) is None:
                self._header_timer = self.loop.call_later(
                    ABSOLUTE_REQUEST_DEADLINE,
                    self._on_header_timeout,
                )

        def _cancel_header_timer(self) -> None:
            if self._header_timer is not None:
                self._header_timer.cancel()
                self._header_timer = None

        def _on_header_timeout(self) -> None:
            self._header_timer = None
            if getattr(self, "cycle", None) is None and self.transport is not None:
                if not self.transport.is_closing():
                    body = b'{"error":"Request Timeout"}'
                    resp = (
                        b"HTTP/1.1 408 Request Timeout\r\n"
                        b"Content-Type: application/json\r\n"
                        b"Connection: close\r\n"
                        + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
                        + body
                    )
                    self.transport.write(resp)
                    self.transport.close()

        def connection_made(self, transport: asyncio.Transport) -> None:
            super().connection_made(transport)
            self._arm_header_timer()

        def data_received(self, data: bytes) -> None:
            if getattr(self, "cycle", None) is None:
                self._arm_header_timer()
            super().data_received(data)
            if getattr(self, "cycle", None) is not None:
                self._cancel_header_timer()

        def connection_lost(self, exc: Exception | None) -> None:
            self._cancel_header_timer()
            super().connection_lost(exc)

    return BoundedH11Protocol


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default=DEFAULT_DB_PATH, help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default=DEFAULT_SPOOL_DIR, help="Directory for spooled payloads")
    args = parser.parse_args()

    _state.configure(db_path=args.db, spool_dir=args.spool_dir)

    config = uvicorn.Config(
        app=app,
        host=DEFAULT_HOST,
        port=args.port,
        http=_build_bounded_http_protocol(),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=5,
        h11_max_incomplete_event_size=65536,
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
