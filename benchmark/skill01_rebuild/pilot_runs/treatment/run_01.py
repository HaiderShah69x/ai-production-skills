"""Standalone Streaming Ingest Service (ASGI 3.0 + bounded HTTP/1.1 transport).

Satisfies CONTRACT.md and concurrency-and-resource-bounds invariants:
- Atomic SQLite WAL-mode idempotency reservation & commit (PRAGMA busy_timeout).
- Streaming chunked spooling to disk with strict MAX_INGRESS_BYTES cap (10 MiB default)
  and constant-memory early-rejection draining (64 KiB / 200 ms).
- Monotonic dual deadlines (TRANSPORT_READ_DEADLINE + ABSOLUTE_REQUEST_DEADLINE)
  enforced at the transport/protocol ingress boundary across both headers and body.
- Bounded concurrency semaphore + explicit OS socket listen backlog + 503 fast-reject.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import errno
import hashlib
import os
import signal
import socket
import sqlite3
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import unquote

import h11

DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536     # 64 KiB
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_SOCKET_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.5
DEFAULT_ABS_DEADLINE = 5.0
DRAIN_MAX_BYTES = 65_536                # 64 KiB
DRAIN_MAX_SECONDS = 0.200               # 200 ms
ACQUIRE_TIMEOUT_SECONDS = 0.050         # 50 ms fast-reject under saturation
SQLITE_BUSY_TIMEOUT_MS = 5_000


@dataclass
class IngestConfig:
    """Runtime configuration parameterized from environment and CLI."""

    host: str = "127.0.0.1"
    port: int = 8000
    db_path: Path = Path("dedup.db")
    spool_dir: Path = Path("./spool")
    max_ingress_bytes: int = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
    stream_chunk_bytes: int = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
    max_concurrency: int = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
    socket_backlog: int = int(os.getenv("SOCKET_BACKLOG", DEFAULT_SOCKET_BACKLOG))
    transport_read_deadline: float = float(
        os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE)
    )
    absolute_request_deadline: float = float(
        os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE)
    )


class IdempotencyStore:
    """SQLite WAL-backed atomic idempotency reservation store."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._initialized = False

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def initialize(self) -> None:
        """Create schema and enable WAL mode."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status TEXT NOT NULL CHECK (status IN ('in_flight', 'committed')),
                    spool_path TEXT,
                    size_bytes INTEGER,
                    created_at REAL NOT NULL,
                    committed_at REAL
                );
                """
            )
            self._initialized = True
        finally:
            conn.close()

    def _ensure_initialized(self) -> None:
        if not self._initialized:
            self.initialize()

    def reserve_key(self, key: str) -> bool:
        """Atomically reserve an idempotency key. Returns True if acquired, False if duplicate."""
        self._ensure_initialized()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                INSERT INTO idempotency_keys (key, status, created_at)
                VALUES (?, 'in_flight', ?)
                ON CONFLICT(key) DO NOTHING;
                """,
                (key, time.time()),
            )
            acquired = cur.rowcount == 1
            conn.execute("COMMIT;")
            return acquired
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def commit_key(self, key: str, spool_path: str, size_bytes: int) -> None:
        """Atomically mark a reserved key as committed."""
        self._ensure_initialized()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'committed',
                    spool_path = ?,
                    size_bytes = ?,
                    committed_at = ?
                WHERE key = ? AND status = 'in_flight';
                """,
                (spool_path, size_bytes, time.time(), key),
            )
            conn.execute("COMMIT;")
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def release_in_flight(self, key: str) -> None:
        """Delete an uncommitted in-flight reservation on abort, timeout, or 413."""
        self._ensure_initialized()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "DELETE FROM idempotency_keys WHERE key = ? AND status = 'in_flight';",
                (key,),
            )
            conn.execute("COMMIT;")
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def _safe_unlink(path: Path | None) -> None:
    if path is not None:
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)


def _final_spool_path(spool_dir: Path, idempotency_key: str) -> Path:
    digest = hashlib.sha256(idempotency_key.encode("utf-8", errors="replace")).hexdigest()
    return spool_dir / f"{digest}.bin"


def _write_chunk_sync(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        written += os.write(fd, view[written:])


def _finalize_spool_sync(fd: int, tmp_path: Path, final_path: Path) -> None:
    os.fsync(fd)
    os.close(fd)
    os.replace(tmp_path, final_path)


async def _send_response(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    body: bytes,
    *,
    close: bool = True,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"text/plain; charset=utf-8"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close:
        headers.append((b"connection", b"close"))
    if extra_headers:
        headers.extend(extra_headers)
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


async def _drain_asgi_stream(receive: Callable[[], Awaitable[dict[str, Any]]]) -> None:
    """Drain up to 64 KiB or 200 ms in constant memory before closing after 413."""
    drained = 0
    deadline = time.monotonic() + DRAIN_MAX_SECONDS
    while drained < DRAIN_MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            message = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, ConnectionError, OSError):
            break
        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained += len(message.get("body", b""))
            if not message.get("more_body", False):
                break


class IngestService:
    """ASGI 3.0 application implementing bounded streaming ingest with SQLite dedup."""

    def __init__(self, config: IngestConfig) -> None:
        self.config = config
        self.store = IdempotencyStore(config.db_path)
        self._semaphore = asyncio.Semaphore(max(1, config.max_concurrency))

    def reconfigure(self, config: IngestConfig) -> None:
        self.config = config
        self.store = IdempotencyStore(config.db_path)
        self._semaphore = asyncio.Semaphore(max(1, config.max_concurrency))
        self.startup()

    def startup(self) -> None:
        self.config.spool_dir.mkdir(parents=True, exist_ok=True)
        self.store.initialize()

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await _send_response(send, 200, b"OK", close=True)
            return

        if path != "/api/v1/ingest":
            await _send_response(send, 404, b"Not Found", close=True)
            return

        if method != "POST":
            await _send_response(send, 405, b"Method Not Allowed", close=True)
            return

        await self._handle_ingest(scope, receive, send)

    async def _handle_lifespan(
        self,
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(self.startup)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        headers_raw: list[tuple[bytes, bytes]] = scope.get("headers", [])
        headers: dict[bytes, bytes] = {k.lower(): v for k, v in headers_raw}

        idem_raw = headers.get(b"x-idempotency-key", b"")
        idem_key = idem_raw.decode("latin-1").strip()
        if not idem_key:
            await _send_response(send, 400, b"Missing or empty X-Idempotency-Key", close=True)
            return

        content_length_raw = headers.get(b"content-length")
        if content_length_raw is not None:
            try:
                declared_len = int(content_length_raw.decode("ascii").strip())
                if declared_len < 0:
                    raise ValueError("negative content-length")
            except ValueError:
                await _send_response(send, 400, b"Invalid Content-Length", close=True)
                return
            if declared_len > self.config.max_ingress_bytes:
                await _send_response(send, 413, b"Payload Too Large", close=True)
                return

        acquired_sem = False
        try:
            await asyncio.wait_for(
                self._semaphore.acquire(), timeout=ACQUIRE_TIMEOUT_SECONDS
            )
            acquired_sem = True
        except asyncio.TimeoutError:
            await _send_response(
                send,
                503,
                b"Service Unavailable",
                close=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        reserved_key = False
        tmp_path: Path | None = None
        fd: int | None = None
        committed = False

        try:
            # Ensure spool directory exists (in case app is used without lifespan)
            self.config.spool_dir.mkdir(parents=True, exist_ok=True)

            # Lock / reserve first, perform I/O after.
            try:
                reserved_key = await asyncio.to_thread(self.store.reserve_key, idem_key)
            except sqlite3.OperationalError:
                await _send_response(
                    send,
                    503,
                    b"Database Busy",
                    close=True,
                    extra_headers=[(b"retry-after", b"1")],
                )
                return

            if not reserved_key:
                await _send_response(send, 409, b"Conflict", close=True)
                return

            tmp_path = self.config.spool_dir / f".tmp-{uuid.uuid4().hex}"
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
            if hasattr(os, "O_BINARY"):
                flags |= os.O_BINARY
            fd = os.open(str(tmp_path), flags, 0o600)

            deadline = time.monotonic() + self.config.absolute_request_deadline
            bytes_read = 0

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise asyncio.TimeoutError("Absolute request deadline exceeded")

                read_timeout = min(self.config.transport_read_deadline, remaining)
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
                msg_type = message.get("type")

                if msg_type == "http.disconnect":
                    raise ConnectionResetError("Client disconnected mid-stream")

                if msg_type != "http.request":
                    continue

                chunk = message.get("body", b"")
                if chunk:
                    bytes_read += len(chunk)
                    if bytes_read > self.config.max_ingress_bytes:
                        # Clean up partial spool and reservation BEFORE responding
                        if fd is not None:
                            with contextlib.suppress(OSError):
                                os.close(fd)
                            fd = None
                        _safe_unlink(tmp_path)
                        tmp_path = None
                        if reserved_key:
                            await asyncio.to_thread(self.store.release_in_flight, idem_key)
                            reserved_key = False
                        await _send_response(send, 413, b"Payload Too Large", close=True)
                        await _drain_asgi_stream(receive)
                        return

                    await asyncio.to_thread(_write_chunk_sync, fd, chunk)

                if not message.get("more_body", False):
                    break

            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise asyncio.TimeoutError("Absolute request deadline exceeded before commit")

            final_path = _final_spool_path(self.config.spool_dir, idem_key)
            await asyncio.to_thread(_finalize_spool_sync, fd, tmp_path, final_path)
            fd = None
            tmp_path = None

            try:
                await asyncio.to_thread(
                    self.store.commit_key, idem_key, str(final_path), bytes_read
                )
            except sqlite3.OperationalError:
                _safe_unlink(final_path)
                await _send_response(
                    send,
                    503,
                    b"Database Busy",
                    close=True,
                    extra_headers=[(b"retry-after", b"1")],
                )
                return

            committed = True
            await _send_response(send, 200, b"OK", close=True)

        except asyncio.TimeoutError:
            with contextlib.suppress(Exception):
                await _send_response(send, 408, b"Request Timeout", close=True)
        except (ConnectionResetError, BrokenPipeError, EOFError):
            # Client disconnected mid-stream: abort and clean up in finally
            pass
        except OSError as exc:
            if exc.errno in (errno.ECONNRESET, errno.EPIPE, errno.ECONNABORTED):
                pass
            else:
                with contextlib.suppress(Exception):
                    await _send_response(send, 503, b"Storage Error", close=True)
        finally:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            _safe_unlink(tmp_path)
            if reserved_key and not committed:
                with contextlib.suppress(sqlite3.Error):
                    await asyncio.to_thread(self.store.release_in_flight, idem_key)
            if acquired_sem:
                self._semaphore.release()


_DEFAULT_CONFIG = IngestConfig()
app = IngestService(_DEFAULT_CONFIG)


async def _write_raw_http_error(
    writer: asyncio.StreamWriter, status: int, reason: str, body: bytes
) -> None:
    payload = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with contextlib.suppress(OSError, ConnectionError):
        writer.write(payload)
        await asyncio.wait_for(writer.drain(), timeout=0.5)


async def _handle_tcp_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    service: IngestService,
    conn_semaphore: asyncio.Semaphore,
) -> None:
    """Protocol/transport ingress boundary enforcing dual deadlines and pool bounds."""
    sock = writer.get_extra_info("socket")
    if sock is not None:
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    acquired = False
    try:
        try:
            await asyncio.wait_for(
                conn_semaphore.acquire(), timeout=ACQUIRE_TIMEOUT_SECONDS
            )
            acquired = True
        except asyncio.TimeoutError:
            await _write_raw_http_error(
                writer, 503, "Service Unavailable", b"Service Unavailable"
            )
            return

        cfg = service.config
        h11_conn = h11.Connection(h11.SERVER)
        abs_deadline = time.monotonic() + cfg.absolute_request_deadline

        # 1. Bounded header read (defeats Slow-Header / Slowloris)
        request_event: h11.Request | None = None
        while request_event is None:
            event = h11_conn.next_event()
            if isinstance(event, h11.Request):
                request_event = event
                break
            if event is h11.NEED_DATA:
                remaining = abs_deadline - time.monotonic()
                if remaining <= 0.0:
                    await _write_raw_http_error(
                        writer, 408, "Request Timeout", b"Request Timeout"
                    )
                    return
                timeout = min(cfg.transport_read_deadline, remaining)
                try:
                    data = await asyncio.wait_for(
                        reader.read(cfg.stream_chunk_bytes), timeout=timeout
                    )
                except asyncio.TimeoutError:
                    await _write_raw_http_error(
                        writer, 408, "Request Timeout", b"Request Timeout"
                    )
                    return
                if not data:
                    return
                try:
                    h11_conn.receive_data(data)
                except h11.RemoteProtocolError:
                    await _write_raw_http_error(
                        writer, 400, "Bad Request", b"Bad Request"
                    )
                    return
            elif isinstance(event, h11.ConnectionClosed):
                return

        # Handle Expect: 100-continue safely without bypassing size cap
        req_headers = [(k.lower(), v) for k, v in request_event.headers]
        header_map = dict(req_headers)
        if header_map.get(b"expect", b"").lower() == b"100-continue":
            cl_raw = header_map.get(b"content-length")
            send_100 = True
            if cl_raw is not None:
                with contextlib.suppress(ValueError):
                    if int(cl_raw.decode("ascii").strip()) > cfg.max_ingress_bytes:
                        send_100 = False
            if send_100:
                with contextlib.suppress(OSError, ConnectionError):
                    writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                    await writer.drain()

        raw_target = request_event.target
        if b"?" in raw_target:
            raw_path, query_string = raw_target.split(b"?", 1)
        else:
            raw_path, query_string = raw_target, b""

        peer = writer.get_extra_info("peername")
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": request_event.http_version.decode("ascii"),
            "method": request_event.method.decode("ascii"),
            "scheme": "http",
            "path": unquote(raw_path.decode("latin-1")),
            "raw_path": raw_path,
            "query_string": query_string,
            "root_path": "",
            "headers": req_headers,
            "client": (peer[0], peer[1]) if isinstance(peer, tuple) and len(peer) >= 2 else None,
            "server": (cfg.host, cfg.port),
        }

        body_done = False
        response_started = False

        async def asgi_receive() -> dict[str, Any]:
            nonlocal body_done
            if body_done:
                return {"type": "http.disconnect"}
            while True:
                try:
                    ev = h11_conn.next_event()
                except h11.RemoteProtocolError:
                    body_done = True
                    return {"type": "http.disconnect"}

                if isinstance(ev, h11.Data):
                    return {
                        "type": "http.request",
                        "body": bytes(ev.data),
                        "more_body": True,
                    }
                if isinstance(ev, h11.EndOfMessage):
                    body_done = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                if ev is h11.NEED_DATA:
                    remaining = abs_deadline - time.monotonic()
                    if remaining <= 0.0:
                        raise asyncio.TimeoutError("Absolute request deadline exceeded")
                    timeout = min(cfg.transport_read_deadline, remaining)
                    data = await asyncio.wait_for(
                        reader.read(cfg.stream_chunk_bytes), timeout=timeout
                    )
                    if not data:
                        body_done = True
                        return {"type": "http.disconnect"}
                    try:
                        h11_conn.receive_data(data)
                    except h11.RemoteProtocolError:
                        body_done = True
                        return {"type": "http.disconnect"}
                else:
                    body_done = True
                    return {"type": "http.disconnect"}

        async def asgi_send(message: dict[str, Any]) -> None:
            nonlocal response_started
            msg_type = message["type"]
            if msg_type == "http.response.start":
                response_started = True
                status = int(message["status"])
                hdrs = list(message.get("headers", []))
                if not any(k.lower() == b"connection" for k, _ in hdrs):
                    hdrs.append((b"connection", b"close"))
                raw = h11_conn.send(h11.Response(status_code=status, headers=hdrs))
                writer.write(raw)
                await writer.drain()
            elif msg_type == "http.response.body":
                if not response_started:
                    return
                body = message.get("body", b"")
                if body:
                    writer.write(h11_conn.send(h11.Data(data=body)))
                if not message.get("more_body", False):
                    writer.write(h11_conn.send(h11.EndOfMessage()))
                await writer.drain()

        await service(scope, asgi_receive, asgi_send)

    except (OSError, ConnectionError, h11.LocalProtocolError):
        pass
    finally:
        with contextlib.suppress(OSError):
            writer.close()
        with contextlib.suppress(OSError, asyncio.TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
        if acquired:
            conn_semaphore.release()


async def _serve(config: IngestConfig) -> None:
    app.reconfigure(config)
    conn_semaphore = asyncio.Semaphore(max(1, config.max_concurrency))

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((config.host, config.port))
    sock.listen(config.socket_backlog)
    sock.setblocking(False)

    server = await asyncio.start_server(
        lambda r, w: _handle_tcp_connection(r, w, app, conn_semaphore),
        sock=sock,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    async with server:
        await stop_event.wait()


def _parse_args(argv: list[str] | None = None) -> IngestConfig:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="TCP port on 127.0.0.1")
    parser.add_argument("--db", type=Path, default=Path("dedup.db"), help="SQLite WAL db path")
    parser.add_argument("--spool-dir", type=Path, default=Path("./spool"), help="Spool directory")
    args = parser.parse_args(argv)
    return IngestConfig(
        host="127.0.0.1",
        port=args.port,
        db_path=args.db,
        spool_dir=args.spool_dir,
    )


def main() -> None:
    config = _parse_args()
    try:
        asyncio.run(_serve(config))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
