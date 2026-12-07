"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md and concurrency/resource-bound invariants."""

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
from typing import Any, Awaitable, Callable

DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_BACKLOG = 2048
DEFAULT_READ_DEADLINE = 2.0
DEFAULT_ABS_DEADLINE = 5.0
DEFAULT_DB_BUSY_TIMEOUT_MS = 3000

EARLY_REJECT_DRAIN_BYTES = 65_536
EARLY_REJECT_DRAIN_TIMEOUT = 0.2

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
DB_BUSY_TIMEOUT_MS = int(os.getenv("DB_BUSY_TIMEOUT_MS", DEFAULT_DB_BUSY_TIMEOUT_MS))

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class IdempotencyStore:
    """Thread-safe SQLite WAL store for atomic idempotency key reservations."""

    def __init__(self, db_path: str, busy_timeout_ms: int = DB_BUSY_TIMEOUT_MS) -> None:
        self.db_path = db_path
        self.busy_timeout_ms = busy_timeout_ms
        self._local = threading.local()

    def _get_conn(self) -> sqlite3.Connection:
        conns: dict[str, sqlite3.Connection] | None = getattr(self._local, "conns", None)
        if conns is None:
            conns = {}
            self._local.conns = conns
        conn = conns.get(self.db_path)
        if conn is None:
            db_parent = Path(self.db_path).parent
            if str(db_parent) not in ("", "."):
                db_parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                self.db_path,
                timeout=self.busy_timeout_ms / 1000.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(f"PRAGMA busy_timeout={int(self.busy_timeout_ms)};")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conns[self.db_path] = conn
        return conn

    def init_db(self) -> None:
        """Initialize the idempotency table and WAL mode."""
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    owner_token TEXT NOT NULL,
                    spool_path TEXT,
                    size_bytes INTEGER,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.execute("COMMIT;")
        except BaseException:
            conn.execute("ROLLBACK;")
            raise

    def reserve_key(self, key: str, owner_token: str) -> bool:
        """Atomically reserve an idempotency key as in-flight. Returns False on conflict."""
        conn = self._get_conn()
        now = time.time()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, owner_token, created_at)
                VALUES (?, 'in_flight', ?, ?)
                ON CONFLICT(key) DO NOTHING;
                """,
                (key, owner_token, now),
            )
            reserved = cur.rowcount == 1
            conn.execute("COMMIT;")
            return reserved
        except BaseException:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise

    def commit_key(self, key: str, owner_token: str, spool_path: str, size_bytes: int) -> bool:
        """Atomically mark a reserved idempotency key as committed."""
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'committed',
                    spool_path = ?,
                    size_bytes = ?
                WHERE key = ? AND owner_token = ? AND status = 'in_flight';
                """,
                (spool_path, size_bytes, key, owner_token),
            )
            committed = cur.rowcount == 1
            conn.execute("COMMIT;")
            return committed
        except BaseException:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise

    def release_key(self, key: str, owner_token: str) -> None:
        """Release an uncommitted in-flight reservation."""
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                DELETE FROM idempotency_keys
                WHERE key = ? AND owner_token = ? AND status = 'in_flight';
                """,
                (key, owner_token),
            )
            conn.execute("COMMIT;")
        except BaseException:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise


async def _send_json(
    send: Send,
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
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(scope: Scope, target_name: bytes) -> bytes | None:
    for name, value in scope.get("headers", ()):
        if name.lower() == target_name:
            return value
    return None


def _write_chunk_sync(fh: Any, chunk: bytes) -> None:
    fh.write(chunk)


def _finalize_spool_sync(fh: Any, tmp_path: str, final_path: str) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


def _cleanup_file_sync(fh: Any | None, *paths: str) -> None:
    if fh is not None:
        try:
            if not fh.closed:
                fh.close()
        except OSError:
            pass
    for p in paths:
        if p:
            try:
                os.unlink(p)
            except FileNotFoundError:
                pass
            except OSError:
                pass


class StreamingIngestApp:
    """ASGI 3.0 Streaming Ingest Service with bounded memory, deadlines, and atomic dedup."""

    def __init__(
        self,
        db_path: str | None = None,
        spool_dir: str | None = None,
    ) -> None:
        self.db_path = db_path or os.getenv("DB_PATH", "dedup.db")
        self.spool_dir = spool_dir or os.getenv("SPOOL_DIR", "./spool")
        self._store = IdempotencyStore(self.db_path)
        self._initialized = False
        self._init_lock = threading.Lock()
        self._semaphore: asyncio.BoundedSemaphore | None = None
        self._semaphore_loop: asyncio.AbstractEventLoop | None = None

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update database and spool directory paths before startup."""
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._store = IdempotencyStore(self.db_path)
        self._initialized = False

    def ensure_initialized(self) -> None:
        """Lazily initialize the spool directory and SQLite WAL database once."""
        if self._initialized:
            return
        with self._init_lock:
            if self._initialized:
                return
            os.makedirs(self.spool_dir, exist_ok=True)
            self._store.init_db()
            self._initialized = True

    def _get_semaphore(self) -> asyncio.BoundedSemaphore:
        loop = asyncio.get_running_loop()
        if self._semaphore is None or self._semaphore_loop is not loop:
            self._semaphore = asyncio.BoundedSemaphore(MAX_CONCURRENCY)
            self._semaphore_loop = loop
        return self._semaphore

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await asyncio.to_thread(self.ensure_initialized)
            await _send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "Method Not Allowed"}, close_connection=True)
                return
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "Not Found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            msg = await receive()
            msg_type = msg["type"]
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(self.ensure_initialized)
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _drain_after_413(self, receive: Receive, abs_deadline: float) -> None:
        """Consume bounded in-flight bytes (<= 64 KiB, <= 200 ms) to avoid TCP RST."""
        drain_deadline = min(abs_deadline, time.monotonic() + EARLY_REJECT_DRAIN_TIMEOUT)
        drained = 0
        while drained < EARLY_REJECT_DRAIN_BYTES:
            remaining = drain_deadline - time.monotonic()
            if remaining <= 0.0:
                break
            try:
                msg = await asyncio.wait_for(receive(), timeout=remaining)
            except (asyncio.TimeoutError, ConnectionError, OSError):
                break
            if msg["type"] == "http.disconnect":
                break
            if msg["type"] == "http.request":
                chunk = msg.get("body", b"")
                drained += len(chunk)
                if not msg.get("more_body", False):
                    break

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        sem = self._get_semaphore()

        try:
            await asyncio.wait_for(sem.acquire(), timeout=POOL_ACQUIRE_TIMEOUT)
        except asyncio.TimeoutError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable", "detail": "concurrency pool saturated"},
                close_connection=True,
            )
            return

        try:
            await self._process_ingest(scope, receive, send, abs_deadline)
        finally:
            sem.release()

    async def _process_ingest(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        abs_deadline: float,
    ) -> None:
        await asyncio.to_thread(self.ensure_initialized)

        raw_key = _get_header(scope, b"x-idempotency-key")
        if raw_key is None:
            await _send_json(
                send,
                400,
                {"error": "Bad Request", "detail": "missing X-Idempotency-Key"},
                close_connection=True,
            )
            return
        try:
            idem_key = raw_key.decode("utf-8").strip()
        except UnicodeDecodeError:
            await _send_json(
                send,
                400,
                {"error": "Bad Request", "detail": "invalid X-Idempotency-Key encoding"},
                close_connection=True,
            )
            return
        if not idem_key:
            await _send_json(
                send,
                400,
                {"error": "Bad Request", "detail": "empty X-Idempotency-Key"},
                close_connection=True,
            )
            return

        raw_cl = _get_header(scope, b"content-length")
        if raw_cl is not None:
            try:
                declared_len = int(raw_cl.decode("ascii").strip())
            except (ValueError, UnicodeDecodeError):
                await _send_json(
                    send,
                    400,
                    {"error": "Bad Request", "detail": "invalid Content-Length"},
                    close_connection=True,
                )
                return
            if declared_len < 0:
                await _send_json(
                    send,
                    400,
                    {"error": "Bad Request", "detail": "negative Content-Length"},
                    close_connection=True,
                )
                return
            if declared_len > MAX_INGRESS_BYTES:
                await _send_json(
                    send,
                    413,
                    {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                    close_connection=True,
                )
                return

        owner_token = uuid.uuid4().hex
        try:
            reserved = await asyncio.to_thread(self._store.reserve_key, idem_key, owner_token)
        except sqlite3.OperationalError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable", "detail": "database busy"},
                close_connection=True,
            )
            return

        if not reserved:
            await _send_json(
                send,
                409,
                {"error": "Conflict", "detail": "duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            return

        tmp_path = os.path.join(self.spool_dir, f".tmp-{owner_token}.spool")
        final_path = os.path.join(self.spool_dir, f"{owner_token}.spool")
        fh: Any | None = None
        committed = False
        bytes_read = 0

        try:
            fh = await asyncio.to_thread(open, tmp_path, "wb")

            while True:
                remaining = abs_deadline - time.monotonic()
                if remaining <= 0.0:
                    await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path)
                    fh = None
                    await _send_json(
                        send,
                        408,
                        {"error": "Request Timeout"},
                        close_connection=True,
                    )
                    return

                read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                try:
                    msg = await asyncio.wait_for(receive(), timeout=read_timeout)
                except asyncio.TimeoutError:
                    await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path)
                    fh = None
                    await _send_json(
                        send,
                        408,
                        {"error": "Request Timeout"},
                        close_connection=True,
                    )
                    return
                except (ConnectionError, OSError):
                    return

                msg_type = msg["type"]
                if msg_type == "http.disconnect":
                    return

                if msg_type == "http.request":
                    chunk: bytes = msg.get("body", b"")
                    if chunk:
                        if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                            await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path)
                            fh = None
                            await asyncio.to_thread(self._store.release_key, idem_key, owner_token)
                            if msg.get("more_body", False):
                                await self._drain_after_413(receive, abs_deadline)
                            await _send_json(
                                send,
                                413,
                                {"error": "Payload Too Large", "max_bytes": MAX_INGRESS_BYTES},
                                close_connection=True,
                            )
                            return

                        await asyncio.to_thread(_write_chunk_sync, fh, chunk)
                        bytes_read += len(chunk)

                    if not msg.get("more_body", False):
                        break

            if time.monotonic() > abs_deadline:
                await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path)
                fh = None
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                return

            await asyncio.to_thread(_finalize_spool_sync, fh, tmp_path, final_path)
            fh = None

            try:
                ok = await asyncio.to_thread(
                    self._store.commit_key,
                    idem_key,
                    owner_token,
                    final_path,
                    bytes_read,
                )
            except sqlite3.OperationalError:
                await _send_json(
                    send,
                    503,
                    {"error": "Service Unavailable", "detail": "database busy"},
                    close_connection=True,
                )
                return

            if not ok:
                await _send_json(
                    send,
                    409,
                    {"error": "Conflict", "detail": "idempotency state conflict"},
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
                    "bytes": bytes_read,
                },
            )
        finally:
            if not committed:
                await asyncio.to_thread(_cleanup_file_sync, fh, tmp_path, final_path)
                try:
                    await asyncio.to_thread(self._store.release_key, idem_key, owner_token)
                except sqlite3.Error:
                    pass


app = StreamingIngestApp()


def _create_bounded_protocol_class() -> type[Any]:
    from uvicorn.protocols.http.h11_impl import H11Protocol

    class BoundedH11Protocol(H11Protocol):
        """H11Protocol enforcing monotonic dual deadlines on header ingestion."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._header_abs_deadline: float | None = None
            self._header_timer: asyncio.TimerHandle | None = None

        def _cancel_header_timer(self) -> None:
            if self._header_timer is not None:
                self._header_timer.cancel()
                self._header_timer = None

        def _arm_header_timer(self) -> None:
            self._cancel_header_timer()
            if self._header_abs_deadline is None:
                self._header_abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
            remaining = self._header_abs_deadline - time.monotonic()
            if remaining <= 0.0:
                self._on_header_timeout()
                return
            delay = min(TRANSPORT_READ_DEADLINE, remaining)
            self._header_timer = self.loop.call_later(delay, self._on_header_timeout)

        def _on_header_timeout(self) -> None:
            self._header_timer = None
            if self.transport is not None and not self.transport.is_closing() and self.cycle is None:
                body = b'{"error":"Request Timeout"}'
                raw = (
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(body)}\r\n".encode("ascii")
                    + b"Connection: close\r\n\r\n"
                    + body
                )
                try:
                    self.transport.write(raw)
                except (ConnectionError, OSError):
                    pass
                self.transport.close()

        def connection_made(self, transport: asyncio.Transport) -> None:
            super().connection_made(transport)
            self._header_abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
            self._arm_header_timer()

        def data_received(self, data: bytes) -> None:
            if self.cycle is None:
                self._arm_header_timer()
            super().data_received(data)
            if self.cycle is not None:
                self._cancel_header_timer()
                self._header_abs_deadline = None

        def on_response_complete(self) -> None:
            self._cancel_header_timer()
            self._header_abs_deadline = None
            super().on_response_complete()

        def connection_lost(self, exc: Exception | None) -> None:
            self._cancel_header_timer()
            self._header_abs_deadline = None
            super().connection_lost(exc)

    return BoundedH11Protocol


def main() -> None:
    """CLI entrypoint for standalone Streaming Ingest Service."""
    import uvicorn

    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Path to spool directory")
    args = parser.parse_args()

    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    app.ensure_initialized()

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=args.port,
        http=_create_bounded_protocol_class(),
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=max(1, int(TRANSPORT_READ_DEADLINE)),
        access_log=False,
        log_level="warning",
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
