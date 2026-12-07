"""Standalone Streaming Ingest Service (ASGI 3.0 + bounded HTTP/1.1 ingress server).

Implements CONTRACT.md and concurrency/resource-bound invariants:
- Atomic SQLite WAL idempotency reservation before I/O, commit after durable spool.
- Parameterized MAX_INGRESS_BYTES (10 MiB) enforced upfront and per-chunk before buffering.
- Early-rejection 413 drain window (64 KiB / 200 ms) to avoid TCP RST.
- Monotonic dual deadlines (per-read idle + 5.0s absolute request deadline) at transport
  and ASGI boundaries for both headers and body.
- Bounded concurrency semaphore with fast-fail HTTP 503 on saturation.
- Guaranteed temp-spool and pending-key cleanup on 413, 408, disconnect, or error.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

# ---------------------------------------------------------------------------
# Parameterized Configuration & Resource Bounds
# ---------------------------------------------------------------------------

DEFAULT_MAX_INGRESS_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
DEFAULT_STREAM_CHUNK_BYTES = 65536            # 64 KiB
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 5.0
DEFAULT_ABS_DEADLINE = 5.0
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
DEFAULT_DB_BUSY_TIMEOUT_MS = 5000
DEFAULT_MAX_HEADER_BYTES = 65536

EARLY_REJECT_DRAIN_BYTES = 65536
EARLY_REJECT_DRAIN_SECONDS = 0.2

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
POOL_ACQUIRE_TIMEOUT = float(os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT))
DB_BUSY_TIMEOUT_MS = int(os.getenv("DB_BUSY_TIMEOUT_MS", DEFAULT_DB_BUSY_TIMEOUT_MS))
MAX_HEADER_BYTES = int(os.getenv("MAX_HEADER_BYTES", DEFAULT_MAX_HEADER_BYTES))


class _ServiceConfig:
    """Mutable runtime configuration updated by CLI flags or env vars."""

    def __init__(self) -> None:
        self.db_path: str = os.getenv("DEDUP_DB_PATH", "dedup.db")
        self.spool_dir: str = os.getenv("SPOOL_DIR", "./spool")
        self.db_initialized: bool = False
        self._semaphore: asyncio.Semaphore | None = None
        self._sem_loop: asyncio.AbstractEventLoop | None = None

    def get_semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if self._semaphore is None or self._sem_loop is not loop:
            self._semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
            self._sem_loop = loop
        return self._semaphore


CONFIG = _ServiceConfig()


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------

class _ClientDisconnected(Exception):
    """Raised when the client closes the connection mid-stream."""


class _PayloadTooLarge(Exception):
    """Raised when Content-Length or streamed body exceeds MAX_INGRESS_BYTES."""


class _RequestTimeout(Exception):
    """Raised when per-read or absolute request deadline is exceeded."""


# ---------------------------------------------------------------------------
# SQLite WAL Persistence & Atomic Idempotency Helpers
# ---------------------------------------------------------------------------

def _connect_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=DB_BUSY_TIMEOUT_MS / 1000.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={DB_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_storage(db_path: str | None = None, spool_dir: str | None = None) -> None:
    """Ensure spool directory and WAL-mode SQLite schema exist."""
    target_db = db_path or CONFIG.db_path
    target_spool = spool_dir or CONFIG.spool_dir
    os.makedirs(target_spool, exist_ok=True)
    db_parent = os.path.dirname(os.path.abspath(target_db))
    if db_parent:
        os.makedirs(db_parent, exist_ok=True)
    conn = _connect_db(target_db)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                spool_path TEXT,
                size_bytes INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            );
            """
        )
    finally:
        conn.close()
    CONFIG.db_initialized = True


def _reserve_idempotency_key_sync(db_path: str, key: str) -> bool:
    """Atomically reserve an idempotency key before performing spool I/O.

    Returns True if reserved, False if already present (PENDING or COMMITTED).
    """
    conn = _connect_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO idempotency_keys (key, status, spool_path, size_bytes, created_at)
            VALUES (?, 'PENDING', NULL, 0, ?);
            """,
            (key, time.time()),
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
    finally:
        conn.close()


def _commit_idempotency_key_sync(db_path: str, key: str, spool_path: str, size_bytes: int) -> bool:
    """Atomically transition a reserved key from PENDING to COMMITTED."""
    conn = _connect_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'COMMITTED', spool_path = ?, size_bytes = ?
            WHERE key = ? AND status = 'PENDING';
            """,
            (spool_path, size_bytes, key),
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
    finally:
        conn.close()


def _release_pending_key_sync(db_path: str, key: str) -> None:
    """Delete an uncommitted PENDING reservation on abort, timeout, or disconnect."""
    conn = _connect_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'PENDING';",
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


def _safe_unlink(path: str | None) -> None:
    if path:
        try:
            os.unlink(path)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# ASGI 3.0 Response Helpers
# ---------------------------------------------------------------------------

async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    if extra_headers:
        headers.extend(extra_headers)
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _remaining_deadline(deadline: float) -> float:
    return max(0.0, deadline - time.monotonic())


# ---------------------------------------------------------------------------
# ASGI 3.0 Application
# ---------------------------------------------------------------------------

async def app(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """Standalone ASGI 3.0 application for Streaming Ingest Service."""
    scope_type = scope.get("type")

    if scope_type == "lifespan":
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(init_storage)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    if not CONFIG.db_initialized:
        await asyncio.to_thread(init_storage)

    method = (scope.get("method") or "GET").upper()
    path = scope.get("path") or "/"
    headers: list[tuple[bytes, bytes]] = scope.get("headers") or []

    # Health probe (unbounded by ingest payload logic, fast response)
    if method == "GET" and path in ("/health", "/"):
        await _send_json(send, 200, {"status": "ok"})
        return

    if path != "/api/v1/ingest":
        await _send_json(send, 404, {"error": "Not Found"}, close_connection=True)
        return

    if method != "POST":
        await _send_json(send, 405, {"error": "Method Not Allowed"}, close_connection=True)
        return

    # Use transport-provided request start time if available so header + body share 5.0s budget
    req_start = scope.get("_request_start_monotonic")
    if not isinstance(req_start, (int, float)):
        req_start = time.monotonic()
    deadline = float(req_start) + ABSOLUTE_REQUEST_DEADLINE

    # Enforce global concurrency bound with fail-fast 503 on saturation
    sem = CONFIG.get_semaphore()
    acquired = False
    if not scope.get("_transport_concurrency_acquired", False):
        try:
            await asyncio.wait_for(sem.acquire(), timeout=POOL_ACQUIRE_TIMEOUT)
            acquired = True
        except asyncio.TimeoutError:
            await _send_json(
                send,
                503,
                {"error": "Service Unavailable"},
                close_connection=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

    try:
        await _handle_ingest(headers, receive, send, deadline)
    finally:
        if acquired:
            sem.release()


async def _handle_ingest(
    headers: list[tuple[bytes, bytes]],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
    deadline: float,
) -> None:
    # 1. Validate mandatory X-Idempotency-Key header
    raw_key = _get_header(headers, b"x-idempotency-key")
    if raw_key is None or not raw_key.strip():
        await _send_json(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key"},
            close_connection=True,
        )
        return
    idem_key = raw_key.strip()

    # 2. Upfront Content-Length validation before any DB reservation or spool I/O
    raw_cl = _get_header(headers, b"content-length")
    if raw_cl is not None:
        try:
            declared_len = int(raw_cl.strip())
            if declared_len < 0:
                raise ValueError("negative")
        except ValueError:
            await _send_json(
                send,
                400,
                {"error": "Invalid Content-Length"},
                close_connection=True,
            )
            return
        if declared_len > MAX_INGRESS_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
                close_connection=True,
            )
            return

    # 3. Atomically reserve idempotency key in SQLite WAL BEFORE any spool file I/O
    try:
        reserved = await asyncio.to_thread(_reserve_idempotency_key_sync, CONFIG.db_path, idem_key)
    except sqlite3.OperationalError:
        await _send_json(
            send,
            503,
            {"error": "Database busy"},
            close_connection=True,
            extra_headers=[(b"retry-after", b"1")],
        )
        return

    if not reserved:
        await _send_json(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key"},
            close_connection=True,
        )
        return

    tmp_path: str | None = None
    final_path: str | None = None
    committed = False
    file_obj = None

    try:
        os.makedirs(CONFIG.spool_dir, exist_ok=True)
        unique_id = uuid.uuid4().hex
        tmp_path = os.path.join(CONFIG.spool_dir, f".tmp_{unique_id}")
        final_path = os.path.join(CONFIG.spool_dir, f"{unique_id}.bin")

        file_obj = open(tmp_path, "wb", buffering=min(STREAM_CHUNK_BYTES, 65536))
        bytes_read = 0

        # 4. Stream incoming chunks incrementally with strict byte cap and monotonic deadline
        while True:
            remaining = _remaining_deadline(deadline)
            if remaining <= 0.0:
                raise _RequestTimeout()

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                message = await asyncio.wait_for(receive(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeout() from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise _ClientDisconnected()

            if msg_type != "http.request":
                continue

            chunk = message.get("body") or b""
            if chunk:
                # Check cap BEFORE writing/buffering
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    raise _PayloadTooLarge()
                bytes_read += len(chunk)
                # Write chunk directly to spool file
                await asyncio.to_thread(file_obj.write, chunk)
                chunk = b""

            if not message.get("more_body", False):
                break

        # Ensure remaining deadline covers durable flush & DB commit
        if _remaining_deadline(deadline) <= 0.0:
            raise _RequestTimeout()

        await asyncio.to_thread(_flush_and_close, file_obj)
        file_obj = None

        await asyncio.to_thread(os.replace, tmp_path, final_path)
        tmp_path = None

        if _remaining_deadline(deadline) <= 0.0:
            _safe_unlink(final_path)
            final_path = None
            raise _RequestTimeout()

        try:
            ok = await asyncio.to_thread(
                _commit_idempotency_key_sync,
                CONFIG.db_path,
                idem_key,
                final_path,
                bytes_read,
            )
        except sqlite3.OperationalError:
            _safe_unlink(final_path)
            final_path = None
            await _send_json(
                send,
                503,
                {"error": "Database busy"},
                close_connection=True,
                extra_headers=[(b"retry-after", b"1")],
            )
            return

        if not ok:
            _safe_unlink(final_path)
            final_path = None
            await _send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_connection=True,
            )
            return

        committed = True
        await _send_json(
            send,
            200,
            {"status": "ingested", "idempotency_key": idem_key, "bytes": bytes_read},
        )

    except _PayloadTooLarge:
        await _send_json(
            send,
            413,
            {"error": "Payload Too Large"},
            close_connection=True,
        )
    except _RequestTimeout:
        await _send_json(
            send,
            408,
            {"error": "Request Timeout"},
            close_connection=True,
        )
    except _ClientDisconnected:
        # Client disconnected mid-stream: abort silently; finally cleans up spool & pending key
        return
    except asyncio.CancelledError:
        raise
    except Exception:
        await _send_json(
            send,
            500,
            {"error": "Internal Server Error"},
            close_connection=True,
        )
    finally:
        if file_obj is not None:
            try:
                file_obj.close()
            except OSError:
                pass
        if not committed:
            _safe_unlink(tmp_path)
            _safe_unlink(final_path)
            try:
                await asyncio.shield(
                    asyncio.to_thread(_release_pending_key_sync, CONFIG.db_path, idem_key)
                )
            except BaseException:
                _release_pending_key_sync(CONFIG.db_path, idem_key)


def _flush_and_close(file_obj: Any) -> None:
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()


# ---------------------------------------------------------------------------
# Bounded HTTP/1.1 Transport Ingress Server (Protocol Boundary Enforcement)
# ---------------------------------------------------------------------------

_STATUS_REASONS = {
    100: "Continue",
    200: "OK",
    201: "Created",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    408: "Request Timeout",
    409: "Conflict",
    413: "Payload Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


async def _write_http_response(
    writer: asyncio.StreamWriter,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body: bytes,
) -> None:
    reason = _STATUS_REASONS.get(status, "OK")
    lines = [f"HTTP/1.1 {status} {reason}\r\n".encode("ascii")]
    for k, v in headers:
        lines.append(k + b": " + v + b"\r\n")
    lines.append(b"\r\n")
    if body:
        lines.append(body)
    writer.write(b"".join(lines))
    await writer.drain()


async def _send_simple_http_error(
    writer: asyncio.StreamWriter,
    status: int,
    message: str,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps({"error": message}, separators=(",", ":")).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
        (b"connection", b"close"),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    try:
        await _write_http_response(writer, status, headers, body)
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass


async def _drain_early_rejection(reader: asyncio.StreamReader) -> None:
    """Drain up to 64 KiB or 200 ms after sending HTTP 413 to avoid TCP RST."""
    drain_deadline = time.monotonic() + EARLY_REJECT_DRAIN_SECONDS
    drained = 0
    while drained < EARLY_REJECT_DRAIN_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            chunk = await asyncio.wait_for(
                reader.read(min(STREAM_CHUNK_BYTES, EARLY_REJECT_DRAIN_BYTES - drained)),
                timeout=remaining,
            )
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        if not chunk:
            break
        drained += len(chunk)


async def _read_headers_bounded(
    reader: asyncio.StreamReader,
    deadline: float,
) -> tuple[str, str, str, list[tuple[bytes, bytes]]]:
    """Read HTTP/1.1 request line and headers under strict monotonic and byte bounds."""
    header_bytes = 0
    lines: list[bytes] = []

    while True:
        remaining = _remaining_deadline(deadline)
        if remaining <= 0.0:
            raise _RequestTimeout()
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise _RequestTimeout() from exc

        if not line:
            raise _ClientDisconnected()

        header_bytes += len(line)
        if header_bytes > MAX_HEADER_BYTES:
            raise _PayloadTooLarge()

        if line in (b"\r\n", b"\n"):
            if not lines:
                # Ignore leading blank lines per RFC 7230
                continue
            break
        lines.append(line.rstrip(b"\r\n"))

    request_line = lines[0].decode("latin-1")
    parts = request_line.split(" ")
    if len(parts) != 3:
        raise ValueError("Malformed request line")
    method, target, version = parts

    raw_path = target.split("?", 1)[0]
    headers: list[tuple[bytes, bytes]] = []
    for hline in lines[1:]:
        if b":" not in hline:
            raise ValueError("Malformed header")
        k, v = hline.split(b":", 1)
        headers.append((k.strip().lower(), v.strip()))

    return method.upper(), raw_path, version, headers


class _HttpBodyStream:
    """Incremental HTTP/1.1 body reader for Content-Length and Transfer-Encoding: chunked."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        headers: list[tuple[bytes, bytes]],
        deadline: float,
    ) -> None:
        self.reader = reader
        self.deadline = deadline
        self.eof = False

        te = _get_header(headers, b"transfer-encoding")
        self.chunked = te is not None and "chunked" in te.lower()

        raw_cl = _get_header(headers, b"content-length")
        self.content_length: int | None = None
        if not self.chunked and raw_cl is not None:
            self.content_length = int(raw_cl.strip())
            if self.content_length == 0:
                self.eof = True
        elif not self.chunked and raw_cl is None:
            self.eof = True

        self._cl_remaining = self.content_length or 0
        self._chunk_remaining = 0
        self._need_chunk_header = self.chunked

    async def _read_exact_bounded(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            remaining = _remaining_deadline(self.deadline)
            if remaining <= 0.0:
                raise _RequestTimeout()
            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                data = await asyncio.wait_for(self.reader.read(n - len(buf)), timeout=timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeout() from exc
            if not data:
                raise _ClientDisconnected()
            buf.extend(data)
        return bytes(buf)

    async def _readline_bounded(self) -> bytes:
        remaining = _remaining_deadline(self.deadline)
        if remaining <= 0.0:
            raise _RequestTimeout()
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            line = await asyncio.wait_for(self.reader.readline(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise _RequestTimeout() from exc
        if not line:
            raise _ClientDisconnected()
        return line

    async def read_chunk(self) -> tuple[bytes, bool]:
        """Return (chunk_bytes, more_body)."""
        if self.eof:
            return b"", False

        if not self.chunked:
            to_read = min(STREAM_CHUNK_BYTES, self._cl_remaining)
            remaining = _remaining_deadline(self.deadline)
            if remaining <= 0.0:
                raise _RequestTimeout()
            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                data = await asyncio.wait_for(self.reader.read(to_read), timeout=timeout)
            except asyncio.TimeoutError as exc:
                raise _RequestTimeout() from exc
            if not data:
                raise _ClientDisconnected()
            self._cl_remaining -= len(data)
            if self._cl_remaining <= 0:
                self.eof = True
                return data, False
            return data, True

        # Chunked transfer decoding
        if self._need_chunk_header:
            size_line = await self._readline_bounded()
            size_hex = size_line.split(b";", 1)[0].strip()
            chunk_size = int(size_hex, 16)
            if chunk_size == 0:
                # Consume trailer headers until blank line
                while True:
                    trailer = await self._readline_bounded()
                    if trailer in (b"\r\n", b"\n"):
                        break
                self.eof = True
                return b"", False
            self._chunk_remaining = chunk_size
            self._need_chunk_header = False

        to_read = min(STREAM_CHUNK_BYTES, self._chunk_remaining)
        data = await self._read_exact_bounded(to_read)
        self._chunk_remaining -= len(data)
        if self._chunk_remaining == 0:
            # Consume trailing CRLF after chunk payload
            crlf = await self._read_exact_bounded(2)
            if crlf != b"\r\n":
                raise ValueError("Malformed chunk terminator")
            self._need_chunk_header = True
        return data, True


async def _handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Protocol/transport ingress handler enforcing pool limits and monotonic deadlines."""
    sem = CONFIG.get_semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), timeout=POOL_ACQUIRE_TIMEOUT)
    except asyncio.TimeoutError:
        await _send_simple_http_error(
            writer,
            503,
            "Service Unavailable",
            extra_headers=[(b"retry-after", b"1")],
        )
        writer.close()
        return

    try:
        keep_alive = True
        while keep_alive:
            req_start = time.monotonic()
            deadline = req_start + ABSOLUTE_REQUEST_DEADLINE

            try:
                method, raw_path, version, headers = await _read_headers_bounded(reader, deadline)
            except _ClientDisconnected:
                return
            except _RequestTimeout:
                await _send_simple_http_error(writer, 408, "Request Timeout")
                return
            except _PayloadTooLarge:
                await _send_simple_http_error(writer, 413, "Header Too Large")
                return
            except ValueError:
                await _send_simple_http_error(writer, 400, "Bad Request")
                return

            conn_hdr = (_get_header(headers, b"connection") or "").lower()
            if version == "HTTP/1.0" or "close" in conn_hdr:
                keep_alive = False

            # Handle Expect: 100-continue cleanly
            expect_hdr = (_get_header(headers, b"expect") or "").lower()
            if expect_hdr == "100-continue":
                raw_cl = _get_header(headers, b"content-length")
                if raw_cl is not None:
                    try:
                        if int(raw_cl.strip()) > MAX_INGRESS_BYTES:
                            await _send_simple_http_error(writer, 413, "Payload Too Large")
                            await _drain_early_rejection(reader)
                            return
                    except ValueError:
                        await _send_simple_http_error(writer, 400, "Invalid Content-Length")
                        return
                writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                await writer.drain()

            try:
                body_stream = _HttpBodyStream(reader, headers, deadline)
            except ValueError:
                await _send_simple_http_error(writer, 400, "Invalid Content-Length")
                return

            response_status = 200
            response_headers: list[tuple[bytes, bytes]] = []
            response_body = bytearray()
            response_sent = False

            async def asgi_receive() -> dict[str, Any]:
                if body_stream.eof:
                    return {"type": "http.request", "body": b"", "more_body": False}
                try:
                    chunk, more = await body_stream.read_chunk()
                    return {"type": "http.request", "body": chunk, "more_body": more}
                except _ClientDisconnected:
                    return {"type": "http.disconnect"}
                except _RequestTimeout:
                    raise
                except ValueError:
                    return {"type": "http.disconnect"}

            async def asgi_send(message: dict[str, Any]) -> None:
                nonlocal response_status, response_headers, response_sent, keep_alive
                mtype = message.get("type")
                if mtype == "http.response.start":
                    response_status = int(message["status"])
                    response_headers = list(message.get("headers") or [])
                    for hk, hv in response_headers:
                        if hk.lower() == b"connection" and hv.lower() == b"close":
                            keep_alive = False
                elif mtype == "http.response.body":
                    chunk = message.get("body") or b""
                    if chunk:
                        response_body.extend(chunk)
                    if not message.get("more_body", False):
                        if not keep_alive and not any(k.lower() == b"connection" for k, _ in response_headers):
                            response_headers.append((b"connection", b"close"))
                        await _write_http_response(
                            writer, response_status, response_headers, bytes(response_body)
                        )
                        response_sent = True

            scope = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": version.replace("HTTP/", ""),
                "method": method,
                "scheme": "http",
                "path": raw_path,
                "raw_path": raw_path.encode("latin-1"),
                "query_string": b"",
                "headers": headers,
                "client": writer.get_extra_info("peername"),
                "server": writer.get_extra_info("sockname"),
                "_request_start_monotonic": req_start,
                "_transport_concurrency_acquired": True,
            }

            await app(scope, asgi_receive, asgi_send)

            if response_status == 413 and response_sent:
                await _drain_early_rejection(reader)
                return

            if not response_sent:
                # Client disconnected mid-stream
                return

    except (ConnectionResetError, BrokenPipeError, OSError):
        return
    finally:
        sem.release()
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionResetError, BrokenPipeError, OSError):
            pass


async def _serve(host: str, port: int) -> None:
    init_storage()
    server = await asyncio.start_server(
        _handle_connection,
        host=host,
        port=port,
        backlog=SOCKET_BACKLOG,
        limit=STREAM_CHUNK_BYTES,
        reuse_address=True,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass

    async with server:
        await stop_event.wait()


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Listen port (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path (default: dedup.db)")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory (default: ./spool)")
    args = parser.parse_args()

    CONFIG.db_path = args.db
    CONFIG.spool_dir = args.spool_dir
    init_storage(CONFIG.db_path, CONFIG.spool_dir)

    try:
        asyncio.run(_serve("127.0.0.1", args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
