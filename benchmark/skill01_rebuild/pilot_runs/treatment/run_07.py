"""Standalone ASGI Streaming Ingest Service (`skill01_rebuild`).

Implements bounded streaming ingestion with:
- Atomic SQLite WAL idempotency deduplication (`dedup.db`)
- Streaming disk spooling (`--spool-dir`) with constant-memory chunking
- Strict ingress size cap (`MAX_INGRESS_BYTES = 10,485,760`) and early-rejection drain
- Monotonic dual deadlines (`TRANSPORT_READ_DEADLINE` + `ABSOLUTE_REQUEST_DEADLINE = 5.0s`)
  enforced at both the transport header boundary and ASGI body streaming layer
- Bounded concurrency semaphore with fast-fail HTTP 503 backpressure
- Guaranteed cleanup of partial spool files and uncommitted idempotency keys on
  oversize rejection, timeout, or client disconnect.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

# ---------------------------------------------------------------------------
# Parameterized Resource & Concurrency Bounds (Invariant 2 & Invariant 3)
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB strict cap
DEFAULT_STREAM_CHUNK_BYTES = 65_536     # 64 KiB streaming chunk size
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.5
DEFAULT_ABS_DEADLINE = 5.0
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_DRAIN_MAX_BYTES = 65_536        # 64 KiB early-rejection drain cap
DEFAULT_DRAIN_TIMEOUT = 0.2             # 200 ms early-rejection drain deadline
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT))
DRAIN_MAX_BYTES = int(os.getenv("DRAIN_MAX_BYTES", DEFAULT_DRAIN_MAX_BYTES))
DRAIN_TIMEOUT = float(os.getenv("DRAIN_TIMEOUT", DEFAULT_DRAIN_TIMEOUT))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_SQLITE_BUSY_TIMEOUT_MS))

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


# ---------------------------------------------------------------------------
# Transport-Boundary Protocol with Monotonic Header Deadlines
# ---------------------------------------------------------------------------
class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing monotonic idle and absolute header deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_start: float | None = None
        self._header_idle_handle: asyncio.TimerHandle | None = None
        self._header_abs_handle: asyncio.TimerHandle | None = None

    def _cancel_header_timers(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
            self._header_idle_handle = None
        if self._header_abs_handle is not None:
            self._header_abs_handle.cancel()
            self._header_abs_handle = None

    def _abort_header_timeout(self) -> None:
        self._cancel_header_timers()
        self._header_start = None
        if self.cycle is not None:
            return
        transport = getattr(self, "transport", None)
        if transport is None or transport.is_closing():
            return
        body = b'{"detail":"Request Timeout"}'
        response = (
            b"HTTP/1.1 408 Request Timeout\r\n"
            b"Content-Type: application/json\r\n"
            b"Connection: close\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
            + body
        )
        try:
            transport.write(response)
        except OSError:
            pass
        finally:
            transport.close()

    def _arm_idle_timer(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
        if self._header_start is not None:
            remaining = max(0.0, self._header_start + ABSOLUTE_REQUEST_DEADLINE - time.monotonic())
            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        else:
            timeout = min(TRANSPORT_READ_DEADLINE, ABSOLUTE_REQUEST_DEADLINE)
        self._header_idle_handle = self.loop.call_later(timeout, self._abort_header_timeout)

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        super().connection_made(transport)
        self._header_start = None
        self._arm_idle_timer()

    def data_received(self, data: bytes) -> None:
        if self.cycle is None:
            now = time.monotonic()
            if self._header_start is None:
                self._header_start = now
                self._header_abs_handle = self.loop.call_later(
                    ABSOLUTE_REQUEST_DEADLINE, self._abort_header_timeout
                )
            self._arm_idle_timer()
        super().data_received(data)
        if self.cycle is not None:
            self._cancel_header_timers()
            self._header_start = None

    def on_response_complete(self) -> None:
        self._cancel_header_timers()
        self._header_start = None
        super().on_response_complete()
        if self.transport is not None and not self.transport.is_closing():
            self._arm_idle_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._cancel_header_timers()
            self._header_start = None
        finally:
            super().connection_lost(exc)


# ---------------------------------------------------------------------------
# SQLite WAL Idempotency Store (Invariant 1 & Invariant 5)
# ---------------------------------------------------------------------------
class IdempotencyStore:
    """Thread-safe SQLite WAL idempotency store with atomic reservation & commit."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self._initialized = False

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def initialize(self) -> None:
        db_parent = Path(self.db_path).parent
        if str(db_parent) not in ("", "."):
            db_parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    spool_path TEXT,
                    size_bytes INTEGER,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                """
            )
            conn.execute("COMMIT;")
            self._initialized = True
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            self.initialize()

    def try_reserve(self, key: str) -> bool:
        """Atomically reserve an idempotency key before streaming I/O.

        Returns True if this caller acquired the exclusive reservation,
        False if the key already exists (in-progress or committed).
        """
        self._ensure_initialized()
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at, updated_at)
                VALUES (?, 'IN_PROGRESS', ?, ?)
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

    def commit(self, key: str, spool_path: str, size_bytes: int) -> bool:
        """Atomically transition an IN_PROGRESS key to COMMITTED."""
        self._ensure_initialized()
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'COMMITTED',
                    spool_path = ?,
                    size_bytes = ?,
                    updated_at = ?
                WHERE key = ? AND status = 'IN_PROGRESS';
                """,
                (spool_path, size_bytes, now, key),
            )
            committed = cur.rowcount == 1
            conn.execute("COMMIT;")
            return committed
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def release_uncommitted(self, key: str) -> None:
        """Remove an IN_PROGRESS reservation on abort, oversize, timeout, or disconnect."""
        if not self._initialized:
            return
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "DELETE FROM idempotency_keys WHERE key = ? AND status = 'IN_PROGRESS';",
                (key,),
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


# ---------------------------------------------------------------------------
# ASGI Application
# ---------------------------------------------------------------------------
class StreamingIngestApp:
    """Standalone ASGI 3.0 application for bounded streaming ingestion."""

    def __init__(
        self,
        db_path: str | Path = "dedup.db",
        spool_dir: str | Path = "./spool",
    ) -> None:
        self.db_path = str(db_path)
        self.spool_dir = Path(spool_dir)
        self.store = IdempotencyStore(self.db_path)
        self._semaphore: asyncio.Semaphore | None = None
        self._semaphore_loop: asyncio.AbstractEventLoop | None = None

    def configure(self, db_path: str | Path, spool_dir: str | Path) -> None:
        self.db_path = str(db_path)
        self.spool_dir = Path(spool_dir)
        self.store = IdempotencyStore(self.db_path)
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self.store.initialize()

    def _get_semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if self._semaphore is None or self._semaphore_loop is not loop:
            self._semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
            self._semaphore_loop = loop
        return self._semaphore

    @staticmethod
    def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
        target = name.lower()
        for k, v in headers:
            if k.lower() == target:
                return v.decode("latin-1")
        return None

    @staticmethod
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

    @staticmethod
    async def _drain_excess_stream(receive: ASGIReceive) -> None:
        """Drain up to DRAIN_MAX_BYTES or DRAIN_TIMEOUT before sending 413."""
        drained = 0
        deadline = time.monotonic() + DRAIN_TIMEOUT
        while drained < DRAIN_MAX_BYTES:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            try:
                event = await asyncio.wait_for(receive(), timeout=remaining)
            except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
                break
            etype = event.get("type")
            if etype == "http.disconnect":
                break
            if etype == "http.request":
                chunk = event.get("body", b"")
                drained += len(chunk)
                if not event.get("more_body", False):
                    break

    @staticmethod
    def _cleanup_file(path: Path | None) -> None:
        if path is None:
            return
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass

    @staticmethod
    def _write_chunk(fh: Any, chunk: bytes) -> None:
        fh.write(chunk)

    @staticmethod
    def _finalize_file(fh: Any, tmp_path: Path, final_path: Path) -> None:
        fh.flush()
        os.fsync(fh.fileno())
        fh.close()
        os.replace(tmp_path, final_path)

    async def _handle_lifespan(self, receive: ASGIReceive, send: ASGISend) -> None:
        while True:
            event = await receive()
            etype = event["type"]
            if etype == "lifespan.startup":
                try:
                    self.spool_dir.mkdir(parents=True, exist_ok=True)
                    await asyncio.to_thread(self.store.initialize)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif etype == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: dict[str, Any],
        receive: ASGIReceive,
        send: ASGISend,
    ) -> None:
        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        idem_key = self._get_header(headers, b"x-idempotency-key")
        if not idem_key or not idem_key.strip():
            await self._send_json(
                send, 400, {"detail": "Missing or empty X-Idempotency-Key header"}, close=True
            )
            return

        # Upfront Content-Length check before reading any body bytes or touching DB/disk.
        raw_cl = self._get_header(headers, b"content-length")
        if raw_cl is not None:
            try:
                declared_length = int(raw_cl)
            except ValueError:
                await self._send_json(
                    send, 400, {"detail": "Invalid Content-Length header"}, close=True
                )
                return
            if declared_length < 0:
                await self._send_json(
                    send, 400, {"detail": "Invalid Content-Length header"}, close=True
                )
                return
            if declared_length > MAX_INGRESS_BYTES:
                await self._send_json(
                    send, 413, {"detail": "Payload Too Large"}, close=True
                )
                return

        # Atomic idempotency reservation BEFORE spool I/O.
        try:
            reserved = await asyncio.to_thread(self.store.try_reserve, idem_key)
        except sqlite3.Error:
            await self._send_json(
                send, 503, {"detail": "Database busy, retry later"}, close=True
            )
            return

        if not reserved:
            await self._send_json(
                send, 409, {"detail": "Duplicate X-Idempotency-Key"}, close=True
            )
            return

        self.spool_dir.mkdir(parents=True, exist_ok=True)
        token = uuid.uuid4().hex
        tmp_path = self.spool_dir / f".tmp-{token}"
        final_path = self.spool_dir / f"{token}.bin"
        fh = None
        committed = False
        bytes_read = 0
        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

        try:
            fh = open(tmp_path, "wb")
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise TimeoutError("Absolute request deadline exceeded")

                read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                try:
                    event = await asyncio.wait_for(receive(), timeout=read_timeout)
                except asyncio.TimeoutError as exc:
                    raise TimeoutError("Transport read deadline exceeded") from exc

                etype = event.get("type")
                if etype == "http.disconnect":
                    raise ConnectionAbortedError("Client disconnected mid-stream")

                if etype != "http.request":
                    continue

                chunk: bytes = event.get("body", b"")
                if chunk:
                    # Process in bounded slices if a server delivers a large chunk.
                    offset = 0
                    chunk_len = len(chunk)
                    while offset < chunk_len:
                        piece = chunk[offset : offset + STREAM_CHUNK_BYTES]
                        bytes_read += len(piece)
                        if bytes_read > MAX_INGRESS_BYTES:
                            fh.close()
                            fh = None
                            self._cleanup_file(tmp_path)
                            await asyncio.to_thread(self.store.release_uncommitted, idem_key)
                            reserved = False
                            await self._drain_excess_stream(receive)
                            await self._send_json(
                                send, 413, {"detail": "Payload Too Large"}, close=True
                            )
                            return
                        await asyncio.to_thread(self._write_chunk, fh, piece)
                        offset += len(piece)

                if not event.get("more_body", False):
                    break

            if time.monotonic() > deadline:
                raise TimeoutError("Absolute request deadline exceeded before commit")

            await asyncio.to_thread(self._finalize_file, fh, tmp_path, final_path)
            fh = None

            if time.monotonic() > deadline:
                raise TimeoutError("Absolute request deadline exceeded after spool")

            ok = await asyncio.to_thread(
                self.store.commit, idem_key, str(final_path), bytes_read
            )
            if not ok:
                self._cleanup_file(final_path)
                await self._send_json(
                    send, 409, {"detail": "Duplicate X-Idempotency-Key"}, close=True
                )
                return

            committed = True
            await self._send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idem_key,
                    "bytes": bytes_read,
                },
            )
        except TimeoutError:
            await self._send_json(send, 408, {"detail": "Request Timeout"}, close=True)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            return
        except sqlite3.Error:
            await self._send_json(
                send, 503, {"detail": "Database busy, retry later"}, close=True
            )
        except OSError:
            await self._send_json(
                send, 503, {"detail": "Storage error, retry later"}, close=True
            )
        finally:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
            if not committed:
                self._cleanup_file(tmp_path)
                self._cleanup_file(final_path)
                if reserved:
                    try:
                        await asyncio.to_thread(self.store.release_uncommitted, idem_key)
                    except sqlite3.Error:
                        pass

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: ASGIReceive,
        send: ASGISend,
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/health", "/"):
            if method in ("GET", "HEAD"):
                await self._send_json(send, 200, {"status": "ok"})
            else:
                await self._send_json(
                    send, 405, {"detail": "Method Not Allowed"}, close=True
                )
            return

        if path != "/api/v1/ingest":
            await self._send_json(send, 404, {"detail": "Not Found"}, close=True)
            return

        if method != "POST":
            await self._send_json(
                send, 405, {"detail": "Method Not Allowed"}, close=True
            )
            return

        sem = self._get_semaphore()
        acquired = False
        try:
            await asyncio.wait_for(sem.acquire(), timeout=POOL_ACQUIRE_TIMEOUT)
            acquired = True
        except asyncio.TimeoutError:
            await self._send_json(
                send, 503, {"detail": "Server busy, concurrency limit reached"}, close=True
            )
            return

        try:
            await self._handle_ingest(scope, receive, send)
        finally:
            if acquired:
                sem.release()


app = StreamingIngestApp(
    db_path=os.getenv("DEDUP_DB", "dedup.db"),
    spool_dir=os.getenv("SPOOL_DIR", "./spool"),
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup DB")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Path to spool directory")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=max(1, int(TRANSPORT_READ_DEADLINE)),
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
