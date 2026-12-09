"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Awaitable, Callable

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", "65536"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "256"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "5.0"))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8000
DEFAULT_DB = os.getenv("DEDUP_DB_PATH", "dedup.db")
DEFAULT_SPOOL_DIR = os.getenv("SPOOL_DIR", "./spool")

ASGIScope = dict[str, Any]
ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


class IdempotencyStore:
    """SQLite-backed idempotency key store configured in WAL mode."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._local = threading.local()
        self._lock = threading.Lock()
        self._connections: list[sqlite3.Connection] = []

    def init_db(self) -> None:
        """Initialize database directory, WAL mode, and schema."""
        parent = os.path.dirname(os.path.abspath(self.db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.commit()
        finally:
            conn.close()

    def _get_conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.db_path, timeout=5.0)
            conn.execute("PRAGMA busy_timeout=5000;")
            self._local.conn = conn
            with self._lock:
                self._connections.append(conn)
        return conn

    def exists(self, key: str) -> bool:
        """Return True if the idempotency key is already committed."""
        conn = self._get_conn()
        cur = conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (key,),
        )
        return cur.fetchone() is not None

    def try_commit_with_file(self, key: str, tmp_path: str, final_path: str) -> bool:
        """Atomically record key and promote spooled file if not a duplicate."""
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE;")
        try:
            cur = conn.execute(
                "INSERT OR IGNORE INTO idempotency_keys (key, created_at) VALUES (?, ?);",
                (key, time.time()),
            )
            if cur.rowcount == 1:
                os.replace(tmp_path, final_path)
                conn.commit()
                return True
            conn.rollback()
            return False
        except BaseException:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise

    def close_all(self) -> None:
        """Close all thread-local database connections."""
        with self._lock:
            for conn in self._connections:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._connections.clear()
        self._local = threading.local()


async def _send_json(
    send: ASGISend,
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
) -> None:
    """Send a JSON HTTP response, ignoring client disconnect write errors."""
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    try:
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
    except (OSError, ConnectionResetError, BrokenPipeError, RuntimeError):
        pass


def _parse_headers(raw_headers: list[tuple[bytes, bytes]]) -> dict[bytes, bytes]:
    """Convert ASGI header pairs into a lowercase-keyed dict (last value wins)."""
    parsed: dict[bytes, bytes] = {}
    for name, value in raw_headers:
        parsed[name.lower()] = value
    return parsed


def _safe_unlink(path: str) -> None:
    """Best-effort file removal without raising if already absent."""
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


class StreamingIngestApp:
    """ASGI application for bounded, idempotent, disk-spooled ingestion."""

    def __init__(self, db_path: str = DEFAULT_DB, spool_dir: str = DEFAULT_SPOOL_DIR) -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._store: IdempotencyStore | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._init_lock = threading.Lock()

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update storage paths before server startup."""
        with self._init_lock:
            if self._store is not None:
                self._store.close_all()
                self._store = None
            self.db_path = db_path
            self.spool_dir = spool_dir

    def _ensure_initialized(self) -> IdempotencyStore:
        if self._store is None:
            with self._init_lock:
                if self._store is None:
                    os.makedirs(self.spool_dir, exist_ok=True)
                    store = IdempotencyStore(self.db_path)
                    store.init_db()
                    self._store = store
        if self._semaphore is None:
            self._semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
        return self._store

    async def __call__(
        self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        store = self._ensure_initialized()
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/health", "/"):
            if method == "GET":
                await _send_json(send, 200, {"status": "ok"})
            else:
                await _send_json(send, 405, {"error": "method not allowed"}, close_connection=True)
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "method not allowed"}, close_connection=True)
                return
            await self._handle_ingest(scope, receive, send, store)
            return

        await _send_json(send, 404, {"error": "not found"})

    async def _handle_lifespan(self, receive: ASGIReceive, send: ASGISend) -> None:
        while True:
            msg = await receive()
            msg_type = msg.get("type")
            if msg_type == "lifespan.startup":
                try:
                    self._ensure_initialized()
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                if self._store is not None:
                    self._store.close_all()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: ASGIScope,
        receive: ASGIReceive,
        send: ASGISend,
        store: IdempotencyStore,
    ) -> None:
        assert self._semaphore is not None
        try:
            await asyncio.wait_for(self._semaphore.acquire(), timeout=0.5)
        except asyncio.TimeoutError:
            await _send_json(send, 503, {"error": "server busy"}, close_connection=True)
            return

        try:
            await self._process_ingest(scope, receive, send, store)
        finally:
            self._semaphore.release()

    async def _process_ingest(
        self,
        scope: ASGIScope,
        receive: ASGIReceive,
        send: ASGISend,
        store: IdempotencyStore,
    ) -> None:
        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        headers = _parse_headers(scope.get("headers", []))

        raw_key = headers.get(b"x-idempotency-key")
        if raw_key is None:
            await _send_json(send, 400, {"error": "missing X-Idempotency-Key"}, close_connection=True)
            return
        idem_key = raw_key.decode("latin-1").strip()
        if not idem_key:
            await _send_json(send, 400, {"error": "empty X-Idempotency-Key"}, close_connection=True)
            return

        raw_cl = headers.get(b"content-length")
        if raw_cl is not None:
            try:
                declared_length = int(raw_cl.decode("ascii").strip())
            except ValueError:
                await _send_json(send, 400, {"error": "invalid Content-Length"}, close_connection=True)
                return
            if declared_length < 0:
                await _send_json(send, 400, {"error": "invalid Content-Length"}, close_connection=True)
                return
            if declared_length > MAX_INGRESS_BYTES:
                await _send_json(send, 413, {"error": "payload too large"}, close_connection=True)
                return

        if await asyncio.to_thread(store.exists, idem_key):
            await _send_json(send, 409, {"error": "duplicate idempotency key"}, close_connection=True)
            return

        token = uuid.uuid4().hex
        tmp_path = os.path.join(self.spool_dir, f".tmp-{token}.part")
        final_path = os.path.join(self.spool_dir, f"{token}.bin")

        bytes_read = 0
        promoted = False
        fh = None

        try:
            fh = open(tmp_path, "wb")
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise TimeoutError("request ingestion deadline exceeded")

                read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                msg = await asyncio.wait_for(receive(), timeout=read_timeout)
                msg_type = msg.get("type")

                if msg_type == "http.disconnect":
                    return

                if msg_type == "http.request":
                    chunk = msg.get("body", b"")
                    if chunk:
                        bytes_read += len(chunk)
                        if bytes_read > MAX_INGRESS_BYTES:
                            fh.close()
                            fh = None
                            _safe_unlink(tmp_path)
                            await _send_json(
                                send,
                                413,
                                {"error": "payload too large"},
                                close_connection=True,
                            )
                            return
                        fh.write(chunk)
                    if not msg.get("more_body", False):
                        break

            fh.flush()
            os.fsync(fh.fileno())
            fh.close()
            fh = None

            committed = await asyncio.to_thread(
                store.try_commit_with_file, idem_key, tmp_path, final_path
            )
            if committed:
                promoted = True
                await _send_json(send, 200, {"status": "ingested", "bytes": bytes_read})
            else:
                await _send_json(
                    send,
                    409,
                    {"error": "duplicate idempotency key"},
                    close_connection=True,
                )
        except (asyncio.TimeoutError, TimeoutError):
            await _send_json(send, 408, {"error": "request timeout"}, close_connection=True)
        except asyncio.CancelledError:
            raise
        except sqlite3.Error:
            await _send_json(send, 503, {"error": "storage unavailable"}, close_connection=True)
        finally:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
            if not promoted:
                _safe_unlink(tmp_path)


class BoundedH11Protocol(H11Protocol):
    """H11 HTTP protocol enforcing a strict header-read deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _arm_header_timer(self) -> None:
        self._cancel_header_timer()
        self._header_timer = self.loop.call_later(
            ABSOLUTE_REQUEST_DEADLINE, self._on_header_timeout
        )

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self.cycle is None and self.transport is not None and not self.transport.is_closing():
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except OSError:
                pass
            self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:
        super().connection_made(transport)
        self._arm_header_timer()

    def handle_events(self) -> None:
        super().handle_events()
        if self.cycle is not None:
            self._cancel_header_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timer()
        super().connection_lost(exc)


app = StreamingIngestApp()


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Port to bind")
    parser.add_argument("--db", type=str, default=DEFAULT_DB, help="SQLite dedup database path")
    parser.add_argument("--spool-dir", type=str, default=DEFAULT_SPOOL_DIR, help="Spool directory path")
    args = parser.parse_args()

    app.configure(db_path=args.db, spool_dir=args.spool_dir)

    config = uvicorn.Config(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        http=BoundedH11Protocol,
        backlog=2048,
        timeout_keep_alive=5,
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
