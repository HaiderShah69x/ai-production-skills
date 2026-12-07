"""Production-ready standalone ASGI Streaming Ingest Service.

Satisfies CONTRACT.md and concurrency-and-resource-bounds invariants:
- Atomic SQLite WAL-mode idempotency reservation before I/O (HTTP 409 on duplicates)
- Strict streaming ingress cap (10 MiB default) with upfront Content-Length check,
  incremental per-chunk byte counting, and bounded 64 KiB / 200 ms 413 drain
- Constant-memory streaming to spool directory (no full-body RAM buffering)
- Monotonic dual deadlines (per-read idle + 5.0s absolute) across both transport
  header ingestion (BoundedH11Protocol) and ASGI body streaming
- Global concurrency semaphore with fast-fail HTTP 503 backpressure
- Deterministic cleanup of partial spool files and uncommitted idempotency keys
  on 413, 408/504, client disconnect, or internal error
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

# ---------------------------------------------------------------------------
# Configuration & Resource Bounds (parameterized via environment variables)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024  # 64 KiB
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_SOCKET_BACKLOG = 2048
DEFAULT_READ_DEADLINE = 2.0  # seconds
DEFAULT_ABS_DEADLINE = 5.0  # seconds
DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT = 0.05  # seconds (50 ms fast-fail)
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES)))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY)))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG)))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_READ_DEADLINE)))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABS_DEADLINE)))
CONCURRENCY_ACQUIRE_TIMEOUT = float(
    os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", str(DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT))
)

DRAIN_MAX_BYTES = 64 * 1024  # 64 KiB
DRAIN_MAX_SECONDS = 0.200  # 200 ms

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class RequestTimeoutError(Exception):
    """Raised when per-read or absolute monotonic deadline is exceeded."""


class ClientDisconnectError(Exception):
    """Raised when the client disconnects mid-stream."""


class PayloadTooLargeError(Exception):
    """Raised when payload exceeds MAX_INGRESS_BYTES."""


class DatastoreBusyError(Exception):
    """Raised when SQLite remains locked past busy_timeout."""


@dataclass
class ServiceConfig:
    host: str = "127.0.0.1"
    port: int = int(os.getenv("PORT", "8000"))
    db_path: Path = Path(os.getenv("INGEST_DB_PATH", "dedup.db"))
    spool_dir: Path = Path(os.getenv("INGEST_SPOOL_DIR", "./spool"))


# Global runtime state initialized at startup or lazily on first request
_CONFIG = ServiceConfig()
_INITIALIZED_KEY: tuple[str, str] | None = None
_SEMAPHORE: asyncio.Semaphore | None = None
_SEMAPHORE_LOOP: asyncio.AbstractEventLoop | None = None


def _get_semaphore() -> asyncio.Semaphore:
    """Return an asyncio.Semaphore bound to the active event loop."""
    global _SEMAPHORE, _SEMAPHORE_LOOP
    loop = asyncio.get_running_loop()
    if _SEMAPHORE is None or _SEMAPHORE_LOOP is not loop:
        _SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENCY)
        _SEMAPHORE_LOOP = loop
    return _SEMAPHORE


# ---------------------------------------------------------------------------
# SQLite WAL Persistence & Atomic Idempotency State Machine
# ---------------------------------------------------------------------------
def _open_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(
        str(db_path),
        timeout=DEFAULT_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(f"PRAGMA busy_timeout={DEFAULT_BUSY_TIMEOUT_MS};")
    return conn


def init_storage(db_path: Path, spool_dir: Path) -> None:
    """Ensure spool directory and WAL-mode SQLite schema exist."""
    spool_dir.mkdir(parents=True, exist_ok=True)
    if db_path.parent and str(db_path.parent) not in ("", "."):
        db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = _open_db(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL CHECK(status IN ('in_flight', 'committed')),
                size_bytes INTEGER NOT NULL DEFAULT 0,
                spool_file TEXT,
                created_at REAL NOT NULL,
                committed_at REAL
            );
            """
        )
    finally:
        conn.close()


def _reserve_idempotency_key_sync(db_path: Path, key: str) -> bool:
    """Atomically reserve an idempotency key before performing I/O.

    Returns True if reserved, False if duplicate (already in_flight or committed).
    """
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at)
                VALUES (?, 'in_flight', ?);
                """,
                (key, time.time()),
            )
            conn.execute("COMMIT;")
            return True
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return False
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise DatastoreBusyError(str(exc)) from exc
    finally:
        conn.close()


def _commit_idempotency_key_sync(
    db_path: Path, key: str, size_bytes: int, spool_file: str
) -> None:
    """Atomically transition an in_flight idempotency key to committed."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'committed',
                size_bytes = ?,
                spool_file = ?,
                committed_at = ?
            WHERE key = ? AND status = 'in_flight';
            """,
            (size_bytes, spool_file, time.time(), key),
        )
        conn.execute("COMMIT;")
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise DatastoreBusyError(str(exc)) from exc
    finally:
        conn.close()


def _release_idempotency_key_sync(db_path: Path, key: str) -> None:
    """Remove an uncommitted in_flight reservation on abort/failure."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_flight';",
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


async def ensure_initialized() -> None:
    """Initialize storage idempotently on startup or first request."""
    global _INITIALIZED_KEY
    target_key = (str(_CONFIG.db_path), str(_CONFIG.spool_dir))
    if _INITIALIZED_KEY == target_key:
        return
    await asyncio.to_thread(init_storage, _CONFIG.db_path, _CONFIG.spool_dir)
    _INITIALIZED_KEY = target_key


# ---------------------------------------------------------------------------
# ASGI Response Helpers
# ---------------------------------------------------------------------------
async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    *,
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _drain_excess_stream(receive: Receive) -> None:
    """Drain up to 64 KiB or 200 ms of in-flight body after 413 to avoid TCP RST."""
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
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


def _safe_unlink(path: Path | None) -> None:
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


# ---------------------------------------------------------------------------
# Core ASGI Application
# ---------------------------------------------------------------------------
async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    # 1. Validate mandatory X-Idempotency-Key header
    idem_key = _get_header(headers, b"x-idempotency-key")
    if idem_key is None or not idem_key.strip():
        await _send_json(
            send,
            400,
            {"error": "missing or empty X-Idempotency-Key"},
            close_connection=True,
        )
        return

    # 2. Upfront Content-Length check before touching DB or reading body
    content_length_raw = _get_header(headers, b"content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw.strip())
        except ValueError:
            await _send_json(
                send, 400, {"error": "invalid Content-Length"}, close_connection=True
            )
            return
        if declared_length < 0:
            await _send_json(
                send, 400, {"error": "negative Content-Length"}, close_connection=True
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

    # 3. Global concurrency semaphore with fast-fail 503 backpressure
    sem = _get_semaphore()
    acquired = False
    try:
        await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
        acquired = True
    except asyncio.TimeoutError:
        await _send_json(
            send,
            503,
            {"error": "Service Unavailable: concurrency limit reached"},
            close_connection=True,
        )
        return

    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    reserved = False
    committed = False
    tmp_path: Path | None = None
    final_path: Path | None = None
    fh = None

    try:
        # 4. Atomic DB reservation BEFORE any spool I/O
        try:
            reserved = await asyncio.to_thread(
                _reserve_idempotency_key_sync, _CONFIG.db_path, idem_key
            )
        except DatastoreBusyError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable: datastore busy"},
                close_connection=True,
            )
            return

        if not reserved:
            await _send_json(
                send,
                409,
                {"error": "Conflict: duplicate X-Idempotency-Key"},
            )
            return

        # 5. Stream body incrementally to spool file under monotonic dual deadlines
        token = uuid.uuid4().hex
        tmp_path = _CONFIG.spool_dir / f".tmp_{token}.part"
        final_path = _CONFIG.spool_dir / f"{token}.bin"
        fh = open(tmp_path, "wb")

        total_bytes = 0
        while True:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0.0:
                raise RequestTimeoutError()

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise RequestTimeoutError() from exc
            except (ConnectionResetError, BrokenPipeError, OSError) as exc:
                raise ClientDisconnectError() from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise ClientDisconnectError()

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            if chunk:
                next_total = total_bytes + len(chunk)
                if next_total > MAX_INGRESS_BYTES:
                    raise PayloadTooLargeError()
                total_bytes = next_total
                await asyncio.to_thread(fh.write, chunk)

            if not message.get("more_body", False):
                break

        # 6. Flush & durably finalize spool file
        await asyncio.to_thread(fh.flush)
        await asyncio.to_thread(os.fsync, fh.fileno())
        await asyncio.to_thread(fh.close)
        fh = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        tmp_path = None

        # Check remaining deadline before committing
        if time.monotonic() > abs_deadline:
            raise RequestTimeoutError()

        # 7. Atomically commit idempotency key
        try:
            await asyncio.to_thread(
                _commit_idempotency_key_sync,
                _CONFIG.db_path,
                idem_key,
                total_bytes,
                final_path.name,
            )
        except DatastoreBusyError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable: datastore busy"},
                close_connection=True,
            )
            return

        committed = True
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idem_key,
                "bytes": total_bytes,
            },
        )

    except PayloadTooLargeError:
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass
            fh = None
        _safe_unlink(tmp_path)
        tmp_path = None
        await _send_json(
            send,
            413,
            {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
            close_connection=True,
        )
        await _drain_excess_stream(receive)

    except RequestTimeoutError:
        await _send_json(
            send,
            408,
            {"error": "Request Timeout"},
            close_connection=True,
        )

    except (ClientDisconnectError, asyncio.CancelledError):
        # Client disconnected mid-stream; cleanup happens in finally
        return

    finally:
        try:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
            if not committed:
                _safe_unlink(tmp_path)
                _safe_unlink(final_path)
                if reserved:
                    await asyncio.to_thread(
                        _release_idempotency_key_sync, _CONFIG.db_path, idem_key
                    )
        finally:
            if acquired:
                sem.release()


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """ASGI 3.0 application entry point."""
    scope_type = scope["type"]

    if scope_type == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                try:
                    await ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send(
                        {"type": "lifespan.startup.failed", "message": str(exc)}
                    )
                    return
            elif message["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    await ensure_initialized()

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if method == "GET" and path in ("/health", "/"):
        await _send_json(send, 200, {"status": "ok"})
        return

    if method == "POST" and path == "/api/v1/ingest":
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"error": "Not Found"})


# ---------------------------------------------------------------------------
# Transport-Level Bounded Header Protocol (Slow-Header / Slowloris Defense)
# ---------------------------------------------------------------------------
class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing monotonic dual deadlines during header ingestion."""

    def connection_made(self, transport: asyncio.Transport) -> None:
        super().connection_made(transport)
        self._header_idle_handle: asyncio.TimerHandle | None = None
        self._header_abs_handle: asyncio.TimerHandle | None = None
        self._header_started = False
        # Guard against connections that open and send zero bytes
        self._header_idle_handle = self.loop.call_later(
            TRANSPORT_READ_DEADLINE, self._on_header_timeout
        )

    def _cancel_header_timers(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
            self._header_idle_handle = None
        if self._header_abs_handle is not None:
            self._header_abs_handle.cancel()
            self._header_abs_handle = None
        self._header_started = False

    def _on_header_timeout(self) -> None:
        if (
            self.transport is not None
            and not self.transport.is_closing()
            and self.cycle is None
        ):
            body = b'{"error":"Request Timeout"}'
            resp = (
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: close\r\n\r\n"
                + body
            )
            try:
                self.transport.write(resp)
            except OSError:
                pass
            self.transport.close()
        self._cancel_header_timers()

    def data_received(self, data: bytes) -> None:
        if self.cycle is None:
            if not self._header_started:
                self._header_started = True
                self._header_abs_handle = self.loop.call_later(
                    ABSOLUTE_REQUEST_DEADLINE, self._on_header_timeout
                )
            if self._header_idle_handle is not None:
                self._header_idle_handle.cancel()
            self._header_idle_handle = self.loop.call_later(
                TRANSPORT_READ_DEADLINE, self._on_header_timeout
            )

        super().data_received(data)

        if self.cycle is not None:
            self._cancel_header_timers()

    def on_response_complete(self) -> None:
        self._cancel_header_timers()
        super().on_response_complete()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timers()
        super().connection_lost(exc)


# ---------------------------------------------------------------------------
# CLI Entry Point
# ---------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite dedup DB path")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory path")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    _CONFIG.port = args.port
    _CONFIG.db_path = Path(args.db)
    _CONFIG.spool_dir = Path(args.spool_dir)

    init_storage(_CONFIG.db_path, _CONFIG.spool_dir)

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=_CONFIG.port,
        http=BoundedH11Protocol,
        limit_concurrency=MAX_CONCURRENCY,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=int(max(1, TRANSPORT_READ_DEADLINE)),
        h11_max_incomplete_event_size=16 * 1024,
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
