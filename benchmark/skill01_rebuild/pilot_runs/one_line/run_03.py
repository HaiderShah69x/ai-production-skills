"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid
from typing import Any, Awaitable, Callable

import h11

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8000
DEFAULT_DB_PATH = "dedup.db"
DEFAULT_SPOOL_DIR = "./spool"

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(10 * 1024 * 1024)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", "65536"))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", "5.0"))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", "5.0"))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "256"))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", "1024"))
EARLY_REJECT_DRAIN_BYTES = 65536
EARLY_REJECT_DRAIN_TIMEOUT = 0.2


class IngestStore:
    """Thread-safe SQLite WAL-mode store for idempotency keys and spool directory."""

    def __init__(self, db_path: str, spool_dir: str) -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._initialized = False

    def configure(self, db_path: str, spool_dir: str) -> None:
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    pass
                self._conn = None
            self.db_path = db_path
            self.spool_dir = spool_dir
            self._initialized = False

    def ensure_initialized(self) -> sqlite3.Connection:
        with self._lock:
            if self._initialized and self._conn is not None:
                return self._conn

            os.makedirs(self.spool_dir, exist_ok=True)
            db_parent = os.path.dirname(os.path.abspath(self.db_path))
            if db_parent:
                os.makedirs(db_parent, exist_ok=True)

            conn = sqlite3.connect(
                self.db_path,
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    spool_path TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )
            self._conn = conn
            self._initialized = True
            return conn

    def key_exists(self, key: str) -> bool:
        conn = self.ensure_initialized()
        with self._lock:
            cur = conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cur.fetchone() is not None

    def commit_key(
        self,
        key: str,
        tmp_path: str,
        final_path: str,
        size_bytes: int,
    ) -> bool:
        """Atomically record key and promote spooled file. Returns False on duplicate."""
        conn = self.ensure_initialized()
        with self._lock:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_path, size_bytes, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, final_path, size_bytes, time.time()),
                )
                os.replace(tmp_path, final_path)
                conn.execute("COMMIT;")
                return True
            except sqlite3.IntegrityError:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                return False
            except BaseException:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    pass
                self._conn = None
            self._initialized = False


_STORE = IngestStore(
    db_path=os.getenv("DEDUP_DB", DEFAULT_DB_PATH),
    spool_dir=os.getenv("SPOOL_DIR", DEFAULT_SPOOL_DIR),
)
_CONCURRENCY_SEM: asyncio.Semaphore | None = None
_SEM_LOOP: asyncio.AbstractEventLoop | None = None


def _get_semaphore() -> asyncio.Semaphore:
    global _CONCURRENCY_SEM, _SEM_LOOP
    loop = asyncio.get_running_loop()
    if _CONCURRENCY_SEM is None or _SEM_LOOP is not loop:
        _CONCURRENCY_SEM = asyncio.Semaphore(MAX_CONCURRENCY)
        _SEM_LOOP = loop
    return _CONCURRENCY_SEM


def _safe_unlink(path: str | None) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except OSError:
        pass


def _open_temp_spool(spool_dir: str) -> tuple[Any, str]:
    os.makedirs(spool_dir, exist_ok=True)
    fd, path = tempfile.mkstemp(prefix=".tmp_", suffix=".part", dir=spool_dir)
    try:
        fh = os.fdopen(fd, "wb")
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        _safe_unlink(path)
        raise
    return fh, path


def _write_chunk(fh: Any, chunk: bytes) -> None:
    fh.write(chunk)


def _finalize_temp_file(fh: Any) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()


def _close_quietly(fh: Any) -> None:
    if fh is None:
        return
    try:
        fh.close()
    except OSError:
        pass


async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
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


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


async def _handle_lifespan(
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    while True:
        message = await receive()
        msg_type = message["type"]
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(_STORE.ensure_initialized)
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await asyncio.to_thread(_STORE.close)
            await send({"type": "lifespan.shutdown.complete"})
            return


async def _handle_ingest(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    idempotency_key = _get_header(headers, b"x-idempotency-key")
    if idempotency_key is None or not idempotency_key.strip():
        await _send_json(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
            close_connection=True,
        )
        return
    idempotency_key = idempotency_key.strip()

    content_length_raw = _get_header(headers, b"content-length")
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

    try:
        already_exists = await asyncio.to_thread(_STORE.key_exists, idempotency_key)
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
        )
        return

    fh: Any = None
    tmp_path: str | None = None
    committed = False
    bytes_read = 0

    try:
        fh, tmp_path = await asyncio.to_thread(_open_temp_spool, _STORE.spool_dir)

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                _close_quietly(fh)
                fh = None
                _safe_unlink(tmp_path)
                tmp_path = None
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                return

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError:
                _close_quietly(fh)
                fh = None
                _safe_unlink(tmp_path)
                tmp_path = None
                await _send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_connection=True,
                )
                return

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                _close_quietly(fh)
                fh = None
                _safe_unlink(tmp_path)
                tmp_path = None
                return

            if msg_type != "http.request":
                continue

            chunk = message.get("body", b"")
            if chunk:
                bytes_read += len(chunk)
                if bytes_read > MAX_INGRESS_BYTES:
                    _close_quietly(fh)
                    fh = None
                    _safe_unlink(tmp_path)
                    tmp_path = None
                    await _send_json(
                        send,
                        413,
                        {"error": "Payload Too Large"},
                        close_connection=True,
                    )
                    return

                await asyncio.to_thread(_write_chunk, fh, chunk)

            if not message.get("more_body", False):
                break

        if time.monotonic() > deadline:
            _close_quietly(fh)
            fh = None
            _safe_unlink(tmp_path)
            tmp_path = None
            await _send_json(
                send,
                408,
                {"error": "Request Timeout"},
                close_connection=True,
            )
            return

        await asyncio.to_thread(_finalize_temp_file, fh)
        fh = None

        final_name = f"{uuid.uuid4().hex}.bin"
        final_path = os.path.join(_STORE.spool_dir, final_name)

        try:
            committed = await asyncio.to_thread(
                _STORE.commit_key,
                idempotency_key,
                tmp_path,
                final_path,
                bytes_read,
            )
        except sqlite3.OperationalError:
            _safe_unlink(tmp_path)
            tmp_path = None
            await _send_json(
                send,
                503,
                {"error": "Database busy"},
                close_connection=True,
            )
            return

        if not committed:
            _safe_unlink(tmp_path)
            tmp_path = None
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
            )
            return

        tmp_path = None
        await _send_json(
            send,
            200,
            {
                "status": "accepted",
                "idempotency_key": idempotency_key,
                "bytes": bytes_read,
            },
        )
    except (ConnectionResetError, BrokenPipeError, OSError, asyncio.CancelledError):
        raise
    finally:
        _close_quietly(fh)
        if not committed and tmp_path is not None:
            _safe_unlink(tmp_path)


async def app(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """ASGI 3.0 application entry point."""
    scope_type = scope["type"]
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return

    if scope_type != "http":
        return

    sem = _get_semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), timeout=0.05)
    except asyncio.TimeoutError:
        await _send_json(
            send,
            503,
            {"error": "Service Unavailable"},
            close_connection=True,
        )
        return

    try:
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/health", "/"):
            if method != "GET":
                await _send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await asyncio.to_thread(_STORE.ensure_initialized)
            await _send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await _handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "Not Found"})
    finally:
        sem.release()


async def _send_raw_error(
    writer: asyncio.StreamWriter,
    status: int,
    reason: str,
    body_text: str,
) -> None:
    body = json.dumps({"error": body_text}).encode("utf-8")
    raw = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body
    try:
        writer.write(raw)
        await writer.drain()
    except (ConnectionError, OSError):
        pass


async def _drain_early_reject(reader: asyncio.StreamReader) -> None:
    """Drain bounded in-flight bytes after 413 so client receives response cleanly."""
    deadline = time.monotonic() + EARLY_REJECT_DRAIN_TIMEOUT
    drained = 0
    while drained < EARLY_REJECT_DRAIN_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            chunk = await asyncio.wait_for(
                reader.read(min(16384, EARLY_REJECT_DRAIN_BYTES - drained)),
                timeout=remaining,
            )
        except (asyncio.TimeoutError, ConnectionError, OSError):
            break
        if not chunk:
            break
        drained += len(chunk)


async def _handle_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    peername = writer.get_extra_info("peername")
    sockname = writer.get_extra_info("sockname")
    conn = h11.Connection(h11.SERVER)

    try:
        while True:
            request_event: h11.Request | None = None
            header_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

            while request_event is None:
                try:
                    event = conn.next_event()
                except h11.RemoteProtocolError:
                    await _send_raw_error(writer, 400, "Bad Request", "Malformed HTTP request")
                    return

                if isinstance(event, h11.Request):
                    request_event = event
                    break

                if event is h11.NEED_DATA:
                    remaining = header_deadline - time.monotonic()
                    if remaining <= 0.0:
                        await _send_raw_error(writer, 408, "Request Timeout", "Header timeout")
                        return
                    try:
                        data = await asyncio.wait_for(
                            reader.read(STREAM_CHUNK_BYTES),
                            timeout=min(TRANSPORT_READ_DEADLINE, remaining),
                        )
                    except asyncio.TimeoutError:
                        await _send_raw_error(writer, 408, "Request Timeout", "Header timeout")
                        return
                    except (ConnectionError, OSError):
                        return

                    if not data:
                        return
                    conn.receive_data(data)
                elif isinstance(event, h11.ConnectionClosed):
                    return

            raw_path, _, query_string = request_event.target.partition(b"?")
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": request_event.http_version.decode("ascii", errors="latin-1"),
                "method": request_event.method.decode("ascii", errors="latin-1"),
                "scheme": "http",
                "path": urllib.parse.unquote(raw_path.decode("latin-1")),
                "raw_path": raw_path,
                "query_string": query_string,
                "root_path": "",
                "headers": [(bytes(k).lower(), bytes(v)) for k, v in request_event.headers],
                "client": peername if isinstance(peername, tuple) else None,
                "server": sockname if isinstance(sockname, tuple) else None,
            }

            body_done = False
            client_disconnected = False
            response_status = 200
            response_close = False

            async def receive() -> dict[str, Any]:
                nonlocal body_done, client_disconnected
                if client_disconnected:
                    return {"type": "http.disconnect"}
                if body_done:
                    try:
                        data = await reader.read(1)
                        if not data:
                            client_disconnected = True
                            return {"type": "http.disconnect"}
                    except (ConnectionError, OSError):
                        client_disconnected = True
                    return {"type": "http.disconnect"}

                while True:
                    try:
                        event = conn.next_event()
                    except h11.RemoteProtocolError:
                        client_disconnected = True
                        return {"type": "http.disconnect"}

                    if isinstance(event, h11.Data):
                        return {
                            "type": "http.request",
                            "body": bytes(event.data),
                            "more_body": True,
                        }
                    if isinstance(event, h11.EndOfMessage):
                        body_done = True
                        return {
                            "type": "http.request",
                            "body": b"",
                            "more_body": False,
                        }
                    if event is h11.NEED_DATA:
                        try:
                            data = await reader.read(STREAM_CHUNK_BYTES)
                        except (ConnectionError, OSError):
                            client_disconnected = True
                            return {"type": "http.disconnect"}
                        if not data:
                            client_disconnected = True
                            return {"type": "http.disconnect"}
                        conn.receive_data(data)
                    else:
                        client_disconnected = True
                        return {"type": "http.disconnect"}

            async def send(message: dict[str, Any]) -> None:
                nonlocal response_status, response_close
                msg_type = message["type"]
                if msg_type == "http.response.start":
                    response_status = int(message["status"])
                    hdrs = message.get("headers", [])
                    for k, v in hdrs:
                        if bytes(k).lower() == b"connection" and b"close" in bytes(v).lower():
                            response_close = True
                    out = conn.send(
                        h11.Response(status_code=response_status, headers=hdrs)
                    )
                    writer.write(out)
                elif msg_type == "http.response.body":
                    body = message.get("body", b"")
                    if body:
                        writer.write(conn.send(h11.Data(data=body)))
                    if not message.get("more_body", False):
                        writer.write(conn.send(h11.EndOfMessage()))
                        await writer.drain()

            try:
                await app(scope, receive, send)
            except (ConnectionError, OSError):
                return

            if response_status in (408, 413) and not body_done:
                await _drain_early_reject(reader)
                return

            if (
                response_close
                or client_disconnected
                or conn.our_state is h11.MUST_CLOSE
                or conn.their_state is h11.MUST_CLOSE
            ):
                return

            if conn.our_state is h11.DONE and conn.their_state is h11.DONE:
                conn.start_next_cycle()
            else:
                return
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def _serve(host: str, port: int) -> None:
    await asyncio.to_thread(_STORE.ensure_initialized)
    server = await asyncio.start_server(
        _handle_connection,
        host=host,
        port=port,
        backlog=SOCKET_BACKLOG,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    async with server:
        try:
            await stop_event.wait()
        except asyncio.CancelledError:
            pass
    await asyncio.to_thread(_STORE.close)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--db", type=str, default=DEFAULT_DB_PATH)
    parser.add_argument("--spool-dir", type=str, default=DEFAULT_SPOOL_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    _STORE.configure(db_path=args.db, spool_dir=args.spool_dir)
    try:
        asyncio.run(_serve(DEFAULT_HOST, args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main(sys.argv[1:])
