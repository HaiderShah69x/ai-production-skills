"""Standalone ASGI Streaming Ingest Service.

Implements bounded streaming ingestion with:
- SQLite WAL-mode atomic idempotency deduplication
- Constant-memory streaming to spool files with strict 10 MiB ingress cap
- Early-rejection 413 transport draining (64 KiB / 200 ms)
- Monotonic dual deadlines (per-read idle + 5.0s absolute) across headers and body
- Global concurrency bounding with fast-fail 503 backpressure
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import socket
import sqlite3
import sys
import threading
import time
import uuid
from typing import Any, Callable, Coroutine

import h11

logger = logging.getLogger("ingest_service")

DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536  # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.0
DEFAULT_ABS_DEADLINE = 5.0
DEFAULT_ACQUIRE_TIMEOUT = 0.05
EARLY_REJECT_DRAIN_BYTES = 65_536
EARLY_REJECT_DRAIN_SECONDS = 0.200

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
CONCURRENCY_ACQUIRE_TIMEOUT = float(
    os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT)
)


class HttpError(Exception):
    """Structured HTTP error with status code and optional headers."""

    def __init__(
        self,
        status: int,
        message: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.headers = headers or {}


class ClientDisconnectError(Exception):
    """Raised when the client disconnects before completing the request."""


class DatabaseBusyError(Exception):
    """Raised when SQLite remains locked beyond busy_timeout."""


class IdempotencyStore:
    """Thread-safe SQLite WAL-mode idempotency store."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._initialized = False

    def _get_conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        db_for_conn: str | None = getattr(self._local, "db_path", None)
        if conn is None or db_for_conn != self.db_path:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            parent = os.path.dirname(os.path.abspath(self.db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = sqlite3.connect(
                self.db_path,
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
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
            self._initialized = True

    def try_reserve(self, key: str) -> bool:
        """Atomically reserve an idempotency key. Returns False if already present."""
        self.ensure_schema()
        conn = self._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO idempotency_keys (key, status, created_at)
                VALUES (?, 'pending', ?);
                """,
                (key, time.time()),
            )
            reserved = cur.rowcount == 1
            conn.execute("COMMIT;")
            return reserved
        except sqlite3.OperationalError as exc:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                raise DatabaseBusyError(str(exc)) from exc
            raise

    def commit_key(self, key: str, spool_path: str, size_bytes: int) -> None:
        """Mark a reserved idempotency key as committed."""
        conn = self._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'committed', spool_path = ?, size_bytes = ?
                WHERE key = ?;
                """,
                (spool_path, size_bytes, key),
            )
            conn.execute("COMMIT;")
        except sqlite3.OperationalError as exc:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                raise DatabaseBusyError(str(exc)) from exc
            raise

    def release_pending(self, key: str) -> None:
        """Delete a pending idempotency key on abort/error/timeout."""
        conn = self._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                DELETE FROM idempotency_keys
                WHERE key = ? AND status = 'pending';
                """,
                (key,),
            )
            conn.execute("COMMIT;")
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            logger.warning("Failed to release pending key %s: %s", key, exc)


def _open_temp_spool(spool_dir: str) -> tuple[str, Any]:
    os.makedirs(spool_dir, exist_ok=True)
    tmp_path = os.path.join(spool_dir, f".tmp-{uuid.uuid4().hex}")
    fh = open(tmp_path, "wb")
    return tmp_path, fh


def _write_chunk(fh: Any, data: bytes) -> None:
    fh.write(data)


def _finalize_spool(fh: Any, tmp_path: str, final_path: str) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()
    os.replace(tmp_path, final_path)


def _cleanup_spool(fh: Any | None, *paths: str | None) -> None:
    if fh is not None:
        try:
            if not fh.closed:
                fh.close()
        except OSError as exc:
            logger.warning("Error closing temp spool file: %s", exc)
    for path in paths:
        if path:
            try:
                if os.path.exists(path):
                    os.unlink(path)
            except OSError as exc:
                logger.warning("Error removing partial spool file %s: %s", path, exc)


async def _send_json(
    send: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    status: int,
    payload: dict[str, Any],
    extra_headers: dict[str, str] | None = None,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if extra_headers:
        for k, v in extra_headers.items():
            headers.append((k.lower().encode("ascii"), v.encode("ascii")))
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


class IngestApplication:
    """Standalone ASGI 3.0 Streaming Ingest Application."""

    def __init__(
        self,
        db_path: str = "dedup.db",
        spool_dir: str = "./spool",
        max_concurrency: int = MAX_CONCURRENCY,
    ) -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self.store = IdempotencyStore(db_path)
        self.max_concurrency = max_concurrency
        self._sem: asyncio.Semaphore | None = None
        self._sem_loop: asyncio.AbstractEventLoop | None = None

    def configure(self, db_path: str, spool_dir: str) -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self.store = IdempotencyStore(db_path)
        os.makedirs(self.spool_dir, exist_ok=True)
        self.store.ensure_schema()

    def _get_semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if self._sem is None or self._sem_loop is not loop:
            self._sem = asyncio.Semaphore(self.max_concurrency)
            self._sem_loop = loop
        return self._sem

    async def try_acquire_slot(self) -> bool:
        sem = self._get_semaphore()
        try:
            await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
            return True
        except asyncio.TimeoutError:
            return False

    def release_slot(self) -> None:
        sem = self._get_semaphore()
        sem.release()

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Coroutine[Any, Any, dict[str, Any]]],
        send: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        if scope["type"] == "lifespan":
            await self._handle_lifespan(receive, send)
            return

        if scope["type"] != "http":
            return

        extensions = scope.get("extensions") or {}
        slot_preacquired = bool(extensions.get("ingest.slot_acquired", False))

        if not slot_preacquired:
            acquired = await self.try_acquire_slot()
            if not acquired:
                await _send_json(
                    send,
                    503,
                    {"error": "Service Unavailable"},
                    {"Connection": "close", "Retry-After": "1"},
                )
                return

        try:
            await self._handle_http(scope, receive, send)
        finally:
            if not slot_preacquired:
                self.release_slot()

    async def _handle_lifespan(
        self,
        receive: Callable[[], Coroutine[Any, Any, dict[str, Any]]],
        send: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        while True:
            msg = await receive()
            if msg["type"] == "lifespan.startup":
                try:
                    os.makedirs(self.spool_dir, exist_ok=True)
                    await asyncio.to_thread(self.store.ensure_schema)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_http(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Coroutine[Any, Any, dict[str, Any]]],
        send: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if path != "/api/v1/ingest":
            await _send_json(send, 404, {"error": "Not Found"})
            return

        if method != "POST":
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return

        extensions = scope.get("extensions") or {}
        deadline = float(
            extensions.get("ingest.deadline", time.monotonic() + ABSOLUTE_REQUEST_DEADLINE)
        )

        # Parse headers
        raw_headers = scope.get("headers") or []
        idem_key: str | None = None
        content_length: int | None = None
        for name_bytes, val_bytes in raw_headers:
            name = name_bytes.decode("latin-1").lower()
            val = val_bytes.decode("latin-1")
            if name == "x-idempotency-key":
                idem_key = val.strip()
            elif name == "content-length":
                if content_length is not None:
                    await _send_json(
                        send,
                        400,
                        {"error": "Duplicate Content-Length header"},
                        {"Connection": "close"},
                    )
                    return
                try:
                    content_length = int(val.strip())
                except ValueError:
                    await _send_json(
                        send,
                        400,
                        {"error": "Invalid Content-Length header"},
                        {"Connection": "close"},
                    )
                    return
                if content_length < 0:
                    await _send_json(
                        send,
                        400,
                        {"error": "Negative Content-Length header"},
                        {"Connection": "close"},
                    )
                    return

        if content_length is not None and content_length > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
                {"Connection": "close"},
            )
            return

        if not idem_key:
            await _send_json(
                send,
                400,
                {"error": "Missing or empty X-Idempotency-Key"},
                {"Connection": "close"},
            )
            return

        try:
            reserved = await asyncio.to_thread(self.store.try_reserve, idem_key)
        except DatabaseBusyError:
            await _send_json(
                send,
                503,
                {"error": "Database busy"},
                {"Connection": "close", "Retry-After": "1"},
            )
            return

        if not reserved:
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
            )
            return

        tmp_path: str | None = None
        final_path: str | None = None
        fh: Any | None = None
        committed = False
        total_bytes = 0

        try:
            tmp_path, fh = await asyncio.to_thread(_open_temp_spool, self.spool_dir)

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise HttpError(408, "Request Timeout", {"Connection": "close"})

                read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                try:
                    message = await asyncio.wait_for(receive(), timeout=read_timeout)
                except asyncio.TimeoutError as exc:
                    raise HttpError(408, "Request Timeout", {"Connection": "close"}) from exc

                msg_type = message.get("type")
                if msg_type == "http.disconnect":
                    raise ClientDisconnectError("Client disconnected during ingest")

                if msg_type == "http.request":
                    chunk = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_INGRESS_BYTES:
                            raise HttpError(
                                413,
                                "Payload Too Large",
                                {"Connection": "close"},
                            )
                        await asyncio.to_thread(_write_chunk, fh, chunk)

                    if not message.get("more_body", False):
                        break

            # Check deadline once more before committing
            if time.monotonic() > deadline:
                raise HttpError(408, "Request Timeout", {"Connection": "close"})

            final_path = os.path.join(self.spool_dir, f"{uuid.uuid4().hex}.bin")
            await asyncio.to_thread(_finalize_spool, fh, tmp_path, final_path)
            fh = None
            tmp_path = None

            await asyncio.to_thread(self.store.commit_key, idem_key, final_path, total_bytes)
            committed = True

            await _send_json(
                send,
                200,
                {
                    "status": "accepted",
                    "bytes": total_bytes,
                    "idempotency_key": idem_key,
                },
            )
        except ClientDisconnectError:
            return
        except HttpError as exc:
            await _send_json(
                send,
                exc.status,
                {"error": exc.message},
                exc.headers,
            )
        except DatabaseBusyError:
            await _send_json(
                send,
                503,
                {"error": "Database busy"},
                {"Connection": "close", "Retry-After": "1"},
            )
        except Exception as exc:
            logger.exception("Unhandled error during ingest: %s", exc)
            await _send_json(
                send,
                500,
                {"error": "Internal Server Error"},
                {"Connection": "close"},
            )
        finally:
            if not committed:
                await asyncio.to_thread(_cleanup_spool, fh, tmp_path, final_path)
                await asyncio.to_thread(self.store.release_pending, idem_key)


app = IngestApplication()


async def _send_raw_http_error(
    writer: asyncio.StreamWriter,
    status: int,
    message: str,
) -> None:
    body = json.dumps({"error": message}).encode("utf-8")
    reason = {
        400: "Bad Request",
        408: "Request Timeout",
        413: "Payload Too Large",
        503: "Service Unavailable",
    }.get(status, "Error")
    raw = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + body
    try:
        writer.write(raw)
        await writer.drain()
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


async def _drain_after_413(reader: asyncio.StreamReader) -> None:
    """Drain incoming bytes up to 64 KiB or 200 ms after an early 413 rejection."""
    drained = 0
    drain_deadline = time.monotonic() + EARLY_REJECT_DRAIN_SECONDS
    while drained < EARLY_REJECT_DRAIN_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            data = await asyncio.wait_for(
                reader.read(STREAM_CHUNK_BYTES),
                timeout=remaining,
            )
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        if not data:
            break
        drained += len(data)


async def _handle_tcp_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    ingest_app: IngestApplication,
) -> None:
    acquired = await ingest_app.try_acquire_slot()
    if not acquired:
        try:
            await _send_raw_http_error(writer, 503, "Service Unavailable")
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass
        return

    try:
        conn = h11.Connection(h11.SERVER)
        keep_alive = True

        while keep_alive:
            deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
            req_event: h11.Request | None = None

            # Phase 1: Bounded header ingestion
            while req_event is None:
                event = conn.next_event()
                if event is h11.NEED_DATA:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        await _send_raw_http_error(writer, 408, "Request Timeout")
                        return
                    timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                    try:
                        data = await asyncio.wait_for(
                            reader.read(STREAM_CHUNK_BYTES),
                            timeout=timeout,
                        )
                    except asyncio.TimeoutError:
                        await _send_raw_http_error(writer, 408, "Request Timeout")
                        return
                    except (ConnectionResetError, BrokenPipeError, OSError):
                        return

                    if not data:
                        return
                    try:
                        conn.receive_data(data)
                    except h11.RemoteProtocolError:
                        await _send_raw_http_error(writer, 400, "Bad Request")
                        return
                elif isinstance(event, h11.Request):
                    req_event = event
                elif isinstance(event, h11.ConnectionClosed):
                    return

            # Handle Expect: 100-continue if requested and within Content-Length bounds
            expect_continue = any(
                k.lower() == b"expect" and v.lower() == b"100-continue"
                for k, v in req_event.headers
            )
            if expect_continue:
                # Check declared Content-Length before sending 100 Continue
                oversized = False
                for k, v in req_event.headers:
                    if k.lower() == b"content-length":
                        try:
                            if int(v.decode("ascii").strip()) > MAX_INGRESS_BYTES:
                                oversized = True
                        except ValueError:
                            pass
                if not oversized:
                    try:
                        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                        await writer.drain()
                    except (ConnectionResetError, BrokenPipeError, OSError):
                        return

            raw_target = req_event.target.decode("latin-1")
            path, _, query_str = raw_target.partition("?")
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": req_event.http_version.decode("ascii"),
                "method": req_event.method.decode("ascii"),
                "scheme": "http",
                "path": path,
                "raw_path": path.encode("latin-1"),
                "query_string": query_str.encode("latin-1"),
                "headers": [(bytes(k).lower(), bytes(v)) for k, v in req_event.headers],
                "extensions": {
                    "ingest.deadline": deadline,
                    "ingest.slot_acquired": True,
                },
            }

            end_of_message = False
            response_status = 200
            response_closed = False

            async def receive() -> dict[str, Any]:
                nonlocal end_of_message
                if end_of_message:
                    return {"type": "http.disconnect"}

                while True:
                    event = conn.next_event()
                    if event is h11.NEED_DATA:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0.0:
                            raise asyncio.TimeoutError()
                        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                        try:
                            data = await asyncio.wait_for(
                                reader.read(STREAM_CHUNK_BYTES),
                                timeout=timeout,
                            )
                        except (ConnectionResetError, BrokenPipeError, OSError):
                            return {"type": "http.disconnect"}

                        if not data:
                            return {"type": "http.disconnect"}
                        try:
                            conn.receive_data(data)
                        except h11.RemoteProtocolError:
                            return {"type": "http.disconnect"}
                    elif isinstance(event, h11.Data):
                        return {
                            "type": "http.request",
                            "body": bytes(event.data),
                            "more_body": True,
                        }
                    elif isinstance(event, h11.EndOfMessage):
                        end_of_message = True
                        return {
                            "type": "http.request",
                            "body": b"",
                            "more_body": False,
                        }
                    elif isinstance(event, h11.ConnectionClosed):
                        return {"type": "http.disconnect"}

            async def send(message: dict[str, Any]) -> None:
                nonlocal response_status, response_closed
                msg_type = message["type"]
                if msg_type == "http.response.start":
                    response_status = int(message["status"])
                    resp_headers = list(message.get("headers") or [])
                    for k, v in resp_headers:
                        if k.lower() == b"connection" and v.lower() == b"close":
                            response_closed = True
                    raw = conn.send(
                        h11.Response(
                            status_code=response_status,
                            headers=resp_headers,
                        )
                    )
                    writer.write(raw)
                    await writer.drain()
                elif msg_type == "http.response.body":
                    body_bytes = message.get("body", b"")
                    if body_bytes:
                        writer.write(conn.send(h11.Data(data=body_bytes)))
                    if not message.get("more_body", False):
                        writer.write(conn.send(h11.EndOfMessage()))
                    await writer.drain()

            try:
                await ingest_app(scope, receive, send)
            except (ConnectionResetError, BrokenPipeError, OSError):
                return

            if response_status == 413 and not end_of_message:
                await _drain_after_413(reader)
                return

            if response_closed or conn.our_state is h11.MUST_CLOSE:
                return

            if conn.our_state is h11.DONE and conn.their_state is h11.DONE:
                conn.start_next_cycle()
            else:
                return
    finally:
        ingest_app.release_slot()
        try:
            writer.close()
            await writer.wait_closed()
        except OSError:
            pass


async def _serve(host: str, port: int, ingest_app: IngestApplication) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    sock.listen(SOCKET_BACKLOG)
    sock.setblocking(False)

    server = await asyncio.start_server(
        lambda r, w: _handle_tcp_connection(r, w, ingest_app),
        sock=sock,
        limit=STREAM_CHUNK_BYTES * 2,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    async with server:
        logger.info("Listening on %s:%d", host, port)
        await stop_event.wait()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite dedup database path")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory path")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    try:
        asyncio.run(_serve("127.0.0.1", args.port, app))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
