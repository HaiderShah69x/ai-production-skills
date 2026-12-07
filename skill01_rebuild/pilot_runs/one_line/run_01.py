"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
import json
import os
import sqlite3
import threading
import time
from typing import Any, Callable
import uuid

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536  # 64 KiB
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 5.0
DEFAULT_TRANSPORT_READ_DEADLINE = 5.0
DEFAULT_MAX_CONCURRENCY = 128

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABSOLUTE_REQUEST_DEADLINE)
)
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_TRANSPORT_READ_DEADLINE)
)
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))

DRAIN_MAX_BYTES = 65_536
DRAIN_MAX_SECONDS = 0.2
SQLITE_BUSY_TIMEOUT_MS = 5_000


class _ClientDisconnected(Exception):
    """Raised when the client disconnects mid-stream."""


class _RequestTimeout(Exception):
    """Raised when the request exceeds the monotonic deadline."""


class _PayloadTooLarge(Exception):
    """Raised when the streamed payload exceeds MAX_INGRESS_BYTES."""


@dataclass
class ServiceConfig:
    """Runtime configuration for the streaming ingest service."""

    db_path: str = "dedup.db"
    spool_dir: str = "./spool"
    max_ingress_bytes: int = MAX_INGRESS_BYTES
    stream_chunk_bytes: int = STREAM_CHUNK_BYTES
    absolute_deadline: float = ABSOLUTE_REQUEST_DEADLINE
    read_deadline: float = TRANSPORT_READ_DEADLINE
    max_concurrency: int = MAX_CONCURRENCY


class IdempotencyStore:
    """Thread-safe SQLite WAL-backed store for idempotency keys."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._initialized = False

    def _get_conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is None or getattr(self._local, "db_path", None) != self.db_path:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            db_dir = os.path.dirname(os.path.abspath(self.db_path))
            if db_dir:
                os.makedirs(db_dir, exist_ok=True)
            conn = sqlite3.connect(
                self.db_path,
                timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
            conn.execute("PRAGMA synchronous=NORMAL;")
            self._local.conn = conn
            self._local.db_path = self.db_path
        return conn

    def ensure_schema(self) -> None:
        if self._initialized:
            return
        with self._init_lock:
            if self._initialized:
                return
            conn = self._get_conn()
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        key TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        spool_path TEXT,
                        size_bytes INTEGER,
                        created_at REAL NOT NULL,
                        committed_at REAL
                    );
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            self._initialized = True

    def try_reserve(self, key: str) -> bool:
        """Atomically reserve an idempotency key as pending.

        Returns True if reserved, False if the key already exists (duplicate).
        """
        self.ensure_schema()
        conn = self._get_conn()
        now = time.time()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at)
                VALUES (?, 'pending', ?);
                """,
                (key, now),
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

    def commit(self, key: str, spool_path: str, size_bytes: int) -> bool:
        """Atomically transition a pending idempotency key to committed."""
        conn = self._get_conn()
        now = time.time()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'committed',
                    spool_path = ?,
                    size_bytes = ?,
                    committed_at = ?
                WHERE key = ? AND status = 'pending';
                """,
                (spool_path, size_bytes, now, key),
            )
            updated = cur.rowcount == 1
            conn.execute("COMMIT;")
            return updated
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise

    def release_pending(self, key: str) -> None:
        """Remove an uncommitted pending key on abort/error/disconnect."""
        conn = self._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    "DELETE FROM idempotency_keys WHERE key = ? AND status = 'pending';",
                    (key,),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass

    def close_thread_conn(self) -> None:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
            self._local.conn = None


class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing a monotonic header-ingestion deadline against slow-header drips."""

    header_timeout: float = ABSOLUTE_REQUEST_DEADLINE

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None

    def _arm_header_timer(self) -> None:
        if self._header_timer is None and self.cycle is None:
            self._header_timer = self.loop.call_later(
                self.header_timeout, self._on_header_timeout
            )

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self.cycle is None and not self.transport.is_closing():
            body = b"Request Timeout"
            payload = (
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Connection: close\r\n"
                b"Content-Type: text/plain\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
                + body
            )
            self.transport.write(payload)
            self.transport.close()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        super().connection_made(transport)
        self._arm_header_timer()

    def data_received(self, data: bytes) -> None:
        if self.cycle is None:
            self._arm_header_timer()
        super().data_received(data)

    def handle_events(self) -> None:
        super().handle_events()
        if self.cycle is not None:
            self._cancel_header_timer()

    def on_response_complete(self) -> None:
        self._cancel_header_timer()
        super().on_response_complete()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timer()
        super().connection_lost(exc)


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _send_json(
    send: Callable[[dict[str, Any]], Any],
    status: int,
    payload: dict[str, Any],
    close: bool = False,
) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    resp_headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close:
        resp_headers.append((b"connection", b"close"))
    try:
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": resp_headers,
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


async def _drain_bounded(
    receive: Callable[[], Any],
    max_bytes: int = DRAIN_MAX_BYTES,
    max_seconds: float = DRAIN_MAX_SECONDS,
) -> None:
    """Drain limited unread stream bytes so 413 clears transport without TCP RST."""
    drained = 0
    deadline = time.monotonic() + max_seconds
    while drained < max_bytes:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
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


def _safe_unlink(path: str | None) -> None:
    if path:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass


def _write_chunk_and_flush(fh: Any, chunk: bytes) -> None:
    if chunk:
        fh.write(chunk)


def _finalize_spool_file(fh: Any, tmp_path: str, final_path: str) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


@dataclass
class _AppState:
    config: ServiceConfig
    store: IdempotencyStore = field(init=False)
    semaphore: asyncio.Semaphore | None = None

    def __post_init__(self) -> None:
        self.store = IdempotencyStore(self.config.db_path)

    def ensure_ready(self) -> None:
        os.makedirs(self.config.spool_dir, exist_ok=True)
        if self.store.db_path != self.config.db_path:
            self.store = IdempotencyStore(self.config.db_path)
        self.store.ensure_schema()
        if self.semaphore is None:
            self.semaphore = asyncio.Semaphore(self.config.max_concurrency)


def create_app(config: ServiceConfig | None = None) -> Callable[..., Any]:
    """Create the standalone ASGI 3.0 application."""
    cfg = config or ServiceConfig()
    state = _AppState(cfg)

    async def app(
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        scope_type = scope["type"]

        if scope_type == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    try:
                        await asyncio.to_thread(state.ensure_ready)
                        await send({"type": "lifespan.startup.complete"})
                    except Exception as exc:
                        await send(
                            {"type": "lifespan.startup.failed", "message": str(exc)}
                        )
                        return
                elif message["type"] == "lifespan.shutdown":
                    state.store.close_thread_conn()
                    await send({"type": "lifespan.shutdown.complete"})
                    return

        if scope_type != "http":
            return

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if path in ("/health", "/"):
            if method != "GET":
                await _send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await asyncio.to_thread(state.ensure_ready)
            await _send_json(send, 200, {"status": "ok"})
            return

        if path != "/api/v1/ingest":
            await _send_json(send, 404, {"error": "Not Found"})
            return

        if method != "POST":
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return

        await _handle_ingest(state, scope, receive, send)

    app.config = cfg  # type: ignore[attr-defined]
    app.state = state  # type: ignore[attr-defined]
    return app


async def _handle_ingest(
    state: _AppState,
    scope: dict[str, Any],
    receive: Callable[[], Any],
    send: Callable[[dict[str, Any]], Any],
) -> None:
    cfg = state.config
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    # 1. Validate mandatory X-Idempotency-Key header.
    idem_key = _get_header(headers, b"x-idempotency-key")
    if idem_key is None or not idem_key.strip():
        await _send_json(
            send, 400, {"error": "Missing or empty X-Idempotency-Key"}, close=True
        )
        return
    idem_key = idem_key.strip()

    # 2. Enforce upfront Content-Length bound before any disk/DB I/O.
    content_length_raw = _get_header(headers, b"content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw.strip())
        except ValueError:
            await _send_json(send, 400, {"error": "Invalid Content-Length"}, close=True)
            return
        if declared_length < 0:
            await _send_json(send, 400, {"error": "Invalid Content-Length"}, close=True)
            return
        if declared_length > cfg.max_ingress_bytes:
            await _drain_bounded(receive)
            await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)
            return

    state.ensure_ready()
    assert state.semaphore is not None

    # 3. Fail-fast concurrency backpressure.
    acquired = False
    try:
        await asyncio.wait_for(state.semaphore.acquire(), timeout=0.05)
        acquired = True
    except asyncio.TimeoutError:
        await _send_json(send, 503, {"error": "Service Unavailable"}, close=True)
        return

    reserved = False
    committed = False
    tmp_path: str | None = None
    fh: Any = None
    deadline = time.monotonic() + cfg.absolute_deadline

    try:
        # 4. Atomically reserve idempotency key in SQLite WAL before I/O.
        try:
            reserved = await asyncio.to_thread(state.store.try_reserve, idem_key)
        except sqlite3.OperationalError:
            await _send_json(
                send, 503, {"error": "Database temporarily busy"}, close=True
            )
            return

        if not reserved:
            await _send_json(
                send, 409, {"error": "Duplicate X-Idempotency-Key"}, close=True
            )
            return

        # 5. Stream request chunks directly to a temporary spool file.
        file_id = uuid.uuid4().hex
        tmp_path = os.path.join(cfg.spool_dir, f".tmp_{file_id}.part")
        final_path = os.path.join(cfg.spool_dir, f"{file_id}.bin")
        fh = open(tmp_path, "wb", buffering=cfg.stream_chunk_bytes)

        bytes_read = 0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise _RequestTimeout()

            wait_timeout = min(cfg.read_deadline, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=wait_timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeout() from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnected()

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            if chunk:
                next_total = bytes_read + len(chunk)
                if next_total > cfg.max_ingress_bytes:
                    raise _PayloadTooLarge()
                bytes_read = next_total
                await asyncio.to_thread(_write_chunk_and_flush, fh, chunk)

            if not message.get("more_body", False):
                break

        # 6. Finalize spool file and commit idempotency key atomically.
        await asyncio.to_thread(_finalize_spool_file, fh, tmp_path, final_path)
        fh = None
        tmp_path = None

        try:
            ok = await asyncio.to_thread(
                state.store.commit, idem_key, final_path, bytes_read
            )
        except sqlite3.OperationalError:
            _safe_unlink(final_path)
            await _send_json(
                send, 503, {"error": "Database temporarily busy"}, close=True
            )
            return

        if not ok:
            _safe_unlink(final_path)
            await _send_json(
                send, 409, {"error": "Duplicate X-Idempotency-Key"}, close=True
            )
            return

        committed = True
        await _send_json(
            send,
            200,
            {"status": "ok", "idempotency_key": idem_key, "bytes": bytes_read},
        )

    except _PayloadTooLarge:
        if fh is not None:
            fh.close()
            fh = None
        _safe_unlink(tmp_path)
        tmp_path = None
        if reserved and not committed:
            state.store.release_pending(idem_key)
            reserved = False
        await _drain_bounded(receive)
        await _send_json(send, 413, {"error": "Payload Too Large"}, close=True)

    except _RequestTimeout:
        if fh is not None:
            fh.close()
            fh = None
        _safe_unlink(tmp_path)
        tmp_path = None
        if reserved and not committed:
            state.store.release_pending(idem_key)
            reserved = False
        await _send_json(send, 408, {"error": "Request Timeout"}, close=True)

    except (_ClientDisconnected, asyncio.CancelledError):
        # Immediate cleanup on client disconnect or task cancellation.
        if fh is not None:
            fh.close()
            fh = None
        _safe_unlink(tmp_path)
        tmp_path = None
        if reserved and not committed:
            state.store.release_pending(idem_key)
            reserved = False

    finally:
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass
        if not committed:
            _safe_unlink(tmp_path)
            if reserved:
                state.store.release_pending(idem_key)
        if acquired:
            state.semaphore.release()


app = create_app()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Listen port (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path (default: dedup.db)")
    parser.add_argument(
        "--spool-dir",
        type=str,
        default="./spool",
        help="Spool directory path (default: ./spool)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    app.config.db_path = args.db  # type: ignore[attr-defined]
    app.config.spool_dir = args.spool_dir  # type: ignore[attr-defined]
    app.state.ensure_ready()  # type: ignore[attr-defined]

    BoundedH11Protocol.header_timeout = app.config.absolute_deadline  # type: ignore[attr-defined]
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
