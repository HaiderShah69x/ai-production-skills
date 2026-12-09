"""Standalone ASGI Streaming Ingest Service (skill01_rebuild)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import h11
import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

# ---------------------------------------------------------------------------
# Parameterized Concurrency & Resource Bounds
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536     # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 3.0             # seconds per idle read
DEFAULT_ABS_DEADLINE = 5.0              # seconds cumulative request deadline
DEFAULT_ACQUIRE_TIMEOUT = 0.05          # seconds to wait for pool slot
DRAIN_MAX_BYTES = 65_536                # 64 KiB early-rejection drain cap
DRAIN_MAX_SECONDS = 0.200               # 200 ms early-rejection drain deadline

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))


class ServiceConfig:
    """Mutable runtime configuration populated from env vars and CLI args."""

    def __init__(self) -> None:
        self.db_path: str = os.getenv("DEDUP_DB_PATH", "dedup.db")
        self.spool_dir: str = os.getenv("SPOOL_DIR", "./spool")
        self.port: int = int(os.getenv("PORT", "8000"))


CONFIG = ServiceConfig()


class StoreContentionError(Exception):
    """Raised when SQLite encounters unrecoverable lock contention."""


class DedupStore:
    """SQLite WAL-backed atomic idempotency key store."""

    def __init__(self, db_path_getter: Callable[[], str]) -> None:
        self._db_path_getter = db_path_getter
        self._initialized_paths: set[str] = set()

    def _connect(self) -> sqlite3.Connection:
        db_path = self._db_path_getter()
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        if db_path not in self._initialized_paths:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    spool_path TEXT,
                    size_bytes INTEGER,
                    created_at REAL NOT NULL
                );
                """
            )
            self._initialized_paths.add(db_path)
        return conn

    def ensure_initialized(self) -> None:
        conn = self._connect()
        conn.close()

    def try_reserve(self, key: str) -> bool:
        """Atomically reserve an idempotency key in PENDING state."""
        conn: sqlite3.Connection | None = None
        try:
            conn = self._connect()
            cur = conn.execute(
                "INSERT OR IGNORE INTO idempotency_keys (key, status, created_at) "
                "VALUES (?, 'PENDING', ?);",
                (key, time.time()),
            )
            return cur.rowcount == 1
        except sqlite3.OperationalError as exc:
            raise StoreContentionError(str(exc)) from exc
        finally:
            if conn is not None:
                conn.close()

    def commit(self, key: str, spool_path: str, size_bytes: int) -> None:
        """Atomically transition a reserved key to COMMITTED."""
        conn: sqlite3.Connection | None = None
        try:
            conn = self._connect()
            conn.execute(
                "UPDATE idempotency_keys "
                "SET status = 'COMMITTED', spool_path = ?, size_bytes = ? "
                "WHERE key = ? AND status = 'PENDING';",
                (spool_path, size_bytes, key),
            )
        except sqlite3.OperationalError as exc:
            raise StoreContentionError(str(exc)) from exc
        finally:
            if conn is not None:
                conn.close()

    def release_pending(self, key: str) -> None:
        """Remove a PENDING reservation when ingestion fails or aborts."""
        conn: sqlite3.Connection | None = None
        try:
            conn = self._connect()
            conn.execute(
                "DELETE FROM idempotency_keys WHERE key = ? AND status = 'PENDING';",
                (key,),
            )
        except sqlite3.OperationalError:
            pass
        finally:
            if conn is not None:
                conn.close()


STORE = DedupStore(lambda: CONFIG.db_path)
_CONCURRENCY_SEM: asyncio.Semaphore | None = None
_SEM_LOOP: asyncio.AbstractEventLoop | None = None


def _get_semaphore() -> asyncio.Semaphore:
    """Return an asyncio.Semaphore bound to the currently running event loop."""
    global _CONCURRENCY_SEM, _SEM_LOOP
    loop = asyncio.get_running_loop()
    if _CONCURRENCY_SEM is None or _SEM_LOOP is not loop:
        _CONCURRENCY_SEM = asyncio.Semaphore(MAX_CONCURRENCY)
        _SEM_LOOP = loop
    return _CONCURRENCY_SEM


# ---------------------------------------------------------------------------
# Transport-Level Bounded HTTP/1.1 Protocol (Slow-Header Protection)
# ---------------------------------------------------------------------------
class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing monotonic per-read and cumulative header deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._awaiting_headers: bool = False
        self._header_idle_handle: asyncio.TimerHandle | None = None
        self._header_abs_handle: asyncio.TimerHandle | None = None

    def _cancel_header_timers(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
            self._header_idle_handle = None
        if self._header_abs_handle is not None:
            self._header_abs_handle.cancel()
            self._header_abs_handle = None

    def _arm_header_timers(self) -> None:
        self._cancel_header_timers()
        self._header_abs_handle = self.loop.call_later(
            ABSOLUTE_REQUEST_DEADLINE, self._on_header_timeout
        )
        self._header_idle_handle = self.loop.call_later(
            TRANSPORT_READ_DEADLINE, self._on_header_timeout
        )

    def _reset_header_idle_timer(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
        self._header_idle_handle = self.loop.call_later(
            TRANSPORT_READ_DEADLINE, self._on_header_timeout
        )
        if self._header_abs_handle is None:
            self._header_abs_handle = self.loop.call_later(
                ABSOLUTE_REQUEST_DEADLINE, self._on_header_timeout
            )

    def _on_header_timeout(self) -> None:
        self._cancel_header_timers()
        if not self._awaiting_headers:
            return
        self._awaiting_headers = False
        if hasattr(self, "transport") and not self.transport.is_closing():
            payload = (
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Content-Type: application/json\r\n"
                b"Content-Length: 29\r\n"
                b"Connection: close\r\n\r\n"
                b'{"error":"Request Timeout"}'
            )
            try:
                self.transport.write(payload)
            except OSError:
                pass
            self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:
        super().connection_made(transport)
        self._awaiting_headers = True
        self._arm_header_timers()

    def data_received(self, data: bytes) -> None:
        if self._awaiting_headers:
            self._reset_header_idle_timer()
        super().data_received(data)
        if self._awaiting_headers and self.conn.their_state is not h11.IDLE:
            self._awaiting_headers = False
            self._cancel_header_timers()

    def on_response_complete(self) -> None:
        super().on_response_complete()
        if hasattr(self, "transport") and not self.transport.is_closing():
            if self.conn.their_state is h11.IDLE:
                self._awaiting_headers = True

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._awaiting_headers = False
            self._cancel_header_timers()
        finally:
            super().connection_lost(exc)


# ---------------------------------------------------------------------------
# ASGI Helpers
# ---------------------------------------------------------------------------
ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


async def _send_json(
    send: ASGISend,
    status: int,
    payload: dict[str, Any],
    close: bool = False,
) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close:
        headers.append((b"connection", b"close"))
    try:
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _unlink_quietly(path: str | None) -> None:
    if path:
        try:
            os.unlink(path)
        except OSError:
            pass


async def _drain_excess_stream(receive: ASGIReceive) -> None:
    """Consume in-flight frames in constant memory up to 64 KiB or 200 ms."""
    drained = 0
    drain_deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, asyncio.CancelledError, OSError):
            break
        if msg.get("type") == "http.disconnect":
            break
        drained += len(msg.get("body", b""))
        if not msg.get("more_body", False):
            break


async def _handle_ingest(
    scope: dict[str, Any],
    receive: ASGIReceive,
    send: ASGISend,
) -> None:
    start_monotonic = time.monotonic()
    deadline = start_monotonic + ABSOLUTE_REQUEST_DEADLINE
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    # 1. Validate X-Idempotency-Key
    idem_key = _get_header(headers, b"x-idempotency-key")
    if idem_key is None or not idem_key.strip():
        await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"}, close=True)
        return
    idem_key = idem_key.strip()

    # 2. Validate declared Content-Length upfront before reserving or reading
    raw_cl = _get_header(headers, b"content-length")
    if raw_cl is not None:
        try:
            declared_len = int(raw_cl)
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length"}, close=True)
            return
        if declared_len < 0:
            await _send_json(send, 400, {"error": "Invalid Content-Length"}, close=True)
            return
        if declared_len > MAX_INGRESS_BYTES:
            await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)
            return

    # 3. Acquire bounded concurrency slot
    sem = _get_semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
    except asyncio.TimeoutError:
        await _send_json(send, 503, {"error": "Service Unavailable"}, close=True)
        return

    reserved = False
    committed = False
    tmp_path: str | None = None
    final_path: str | None = None
    file_obj = None

    try:
        # 4. Atomic idempotency reservation
        try:
            reserved = await asyncio.to_thread(STORE.try_reserve, idem_key)
        except StoreContentionError:
            await _send_json(send, 503, {"error": "Service Unavailable"}, close=True)
            return

        if not reserved:
            await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"}, close=True)
            return

        # 5. Prepare streaming spool file
        spool_dir = Path(CONFIG.spool_dir)
        await asyncio.to_thread(spool_dir.mkdir, parents=True, exist_ok=True)
        uid = uuid.uuid4().hex
        tmp_path = str(spool_dir / f".tmp-{uid}.part")
        final_path = str(spool_dir / f"{uid}.bin")
        file_obj = await asyncio.to_thread(open, tmp_path, "wb", STREAM_CHUNK_BYTES)

        # 6. Stream body with dual monotonic deadlines and incremental byte cap
        bytes_read = 0
        more_body = True
        while more_body:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                await _send_json(send, 408, {"error": "Request Timeout"}, close=True)
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                await _send_json(send, 408, {"error": "Request Timeout"}, close=True)
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                return

            chunk = message.get("body", b"")
            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    await asyncio.to_thread(file_obj.close)
                    file_obj = None
                    await asyncio.to_thread(_unlink_quietly, tmp_path)
                    tmp_path = None
                    await _drain_excess_stream(receive)
                    await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)
                    return

                # Write in bounded chunks to keep memory flat
                offset = 0
                while offset < len(chunk):
                    piece = chunk[offset : offset + STREAM_CHUNK_BYTES]
                    await asyncio.to_thread(file_obj.write, piece)
                    offset += len(piece)

            more_body = bool(message.get("more_body", False))

        # 7. Flush, fsync/close, rename, and commit idempotency key
        await asyncio.to_thread(file_obj.flush)
        await asyncio.to_thread(file_obj.close)
        file_obj = None
        await asyncio.to_thread(os.replace, tmp_path, final_path)
        tmp_path = None

        if deadline - time.monotonic() <= 0.0:
            await asyncio.to_thread(_unlink_quietly, final_path)
            final_path = None
            await _send_json(send, 408, {"error": "Request Timeout"}, close=True)
            return

        try:
            await asyncio.to_thread(STORE.commit, idem_key, final_path, bytes_read)
        except StoreContentionError:
            await asyncio.to_thread(_unlink_quietly, final_path)
            final_path = None
            await _send_json(send, 503, {"error": "Service Unavailable"}, close=True)
            return

        committed = True
        await _send_json(
            send,
            200,
            {"status": "accepted", "idempotency_key": idem_key, "bytes": bytes_read},
        )
    except (ConnectionResetError, BrokenPipeError, OSError, asyncio.CancelledError):
        return
    finally:
        if file_obj is not None:
            try:
                await asyncio.to_thread(file_obj.close)
            except OSError:
                pass
        if not committed:
            await asyncio.to_thread(_unlink_quietly, tmp_path)
            await asyncio.to_thread(_unlink_quietly, final_path)
            if reserved:
                await asyncio.to_thread(STORE.release_pending, idem_key)
        sem.release()


async def app(
    scope: dict[str, Any],
    receive: ASGIReceive,
    send: ASGISend,
) -> None:
    """Top-level ASGI 3.0 application."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        while True:
            msg = await receive()
            if msg["type"] == "lifespan.startup":
                try:
                    os.makedirs(CONFIG.spool_dir, exist_ok=True)
                    await asyncio.to_thread(STORE.ensure_initialized)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if path in ("/health", "/"):
        if method != "GET":
            await _send_json(send, 405, {"error": "Method Not Allowed"}, close=True)
            return
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"error": "Method Not Allowed"}, close=True)
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not Found"})


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup DB")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    return parser.parse_args(argv)


def main() -> None:
    args = _parse_args(sys.argv[1:])
    CONFIG.port = args.port
    CONFIG.db_path = args.db
    CONFIG.spool_dir = args.spool_dir

    os.makedirs(CONFIG.spool_dir, exist_ok=True)
    STORE.ensure_initialized()

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=CONFIG.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        limit_concurrency=MAX_CONCURRENCY,
        timeout_keep_alive=int(max(1, TRANSPORT_READ_DEADLINE)),
        log_level="warning",
    )


if __name__ == "__main__":
    main()
