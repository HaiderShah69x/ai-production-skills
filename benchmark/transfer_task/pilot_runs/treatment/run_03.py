"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import struct
import sys
import tempfile
import time
from typing import Any

import h11
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

if os.name == "nt":
    import msvcrt
else:
    import fcntl


# ---------------------------------------------------------------------------
# Parameterized Configuration & Resource Bounds
# ---------------------------------------------------------------------------

DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.0
DEFAULT_ABS_DEADLINE = 4.0
DEFAULT_BUSY_TIMEOUT_MS = 5_000
DEFAULT_POOL_ACQUIRE_TIMEOUT = 0.05
MAX_CSV_LINE_BYTES = 8_192

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE)
)
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE)
)
SQLITE_BUSY_TIMEOUT_MS = int(
    os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS)
)
POOL_ACQUIRE_TIMEOUT = float(
    os.getenv("POOL_ACQUIRE_TIMEOUT", DEFAULT_POOL_ACQUIRE_TIMEOUT)
)

RECORD_STRUCT = struct.Struct("qqq")
logger = logging.getLogger("transfer_task")


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class BoundedStreamError(Exception):
    """Structured error raised during bounded stream ingestion."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


# ---------------------------------------------------------------------------
# Multi-Process IPC Slot Limiter (OS File-Lock Token Bucket)
# ---------------------------------------------------------------------------


class IPCSlotLimiter:
    """Coordinates concurrency slots across distinct OS processes via file locks."""

    def __init__(self, db_path: str, max_slots: int) -> None:
        self.max_slots = max(1, max_slots)
        digest = hashlib.sha256(os.path.abspath(db_path).encode("utf-8")).hexdigest()[:16]
        self._lock_path = os.path.join(
            tempfile.gettempdir(), f"transfer_task_ipc_{digest}.lock"
        )
        self._fd: int | None = None
        self._next_slot = 0
        self._init_lock_file()

    def _init_lock_file(self) -> None:
        fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, 0o666)
        try:
            size = os.lseek(fd, 0, os.SEEK_END)
            if size < self.max_slots:
                os.write(fd, b"\x00" * (self.max_slots - size))
        finally:
            os.close(fd)

    def try_acquire(self) -> int | None:
        """Attempt non-blocking acquisition of one OS-level slot; returns slot index or None."""
        fd = os.open(self._lock_path, os.O_RDWR)
        try:
            start = self._next_slot
            for offset in range(self.max_slots):
                slot = (start + offset) % self.max_slots
                if self._try_lock_byte(fd, slot):
                    self._next_slot = (slot + 1) % self.max_slots
                    return slot
            os.close(fd)
            return None
        except OSError:
            os.close(fd)
            return None

    def acquire_with_fd(self) -> tuple[int, int] | None:
        """Acquire a slot and return (fd, slot) so the caller owns the lock lifetime."""
        fd = os.open(self._lock_path, os.O_RDWR)
        try:
            start = self._next_slot
            for offset in range(self.max_slots):
                slot = (start + offset) % self.max_slots
                if self._try_lock_byte(fd, slot):
                    self._next_slot = (slot + 1) % self.max_slots
                    return (fd, slot)
            os.close(fd)
            return None
        except OSError:
            os.close(fd)
            return None

    @staticmethod
    def release_fd(fd: int, slot: int) -> None:
        """Release the OS-level byte lock and close the file descriptor."""
        try:
            os.lseek(fd, slot, os.SEEK_SET)
            if os.name == "nt":
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.lockf(fd, fcntl.LOCK_UN, 1, slot, os.SEEK_SET)
        except OSError as exc:
            logger.debug("IPC lock release error: %s", exc)
        finally:
            try:
                os.close(fd)
            except OSError as exc:
                logger.debug("IPC fd close error: %s", exc)

    @staticmethod
    def _try_lock_byte(fd: int, slot: int) -> bool:
        try:
            os.lseek(fd, slot, os.SEEK_SET)
            if os.name == "nt":
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, slot, os.SEEK_SET)
            return True
        except OSError:
            return False


# ---------------------------------------------------------------------------
# Transport-Boundary Protocol with Monotonic Dual Header Deadlines
# ---------------------------------------------------------------------------


class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing monotonic per-read and absolute header ingestion deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None
        self._header_abs_deadline: float | None = None
        self._awaiting_headers: bool = False

    def connection_made(self, transport: asyncio.Transport) -> None:
        super().connection_made(transport)
        self._start_header_deadline()

    def data_received(self, data: bytes) -> None:
        if not self._awaiting_headers and getattr(self, "cycle", None) is None:
            self._start_header_deadline()
        if self._awaiting_headers:
            now = time.monotonic()
            if (
                self._header_abs_deadline is not None
                and now >= self._header_abs_deadline
            ):
                self._abort_header_timeout()
                return
        super().data_received(data)
        # If headers are still incomplete (no active cycle yet), refresh per-read timer
        if self._awaiting_headers:
            if getattr(self, "cycle", None) is not None or (
                self.conn.their_state != h11.IDLE
                and self.conn.their_state != h11.SEND_RESPONSE
            ):
                self._cancel_header_timer()
                self._awaiting_headers = False
            else:
                self._schedule_next_header_tick()

    def on_response_complete(self) -> None:
        super().on_response_complete()
        # Reset for potential next keep-alive request
        self._cancel_header_timer()
        self._awaiting_headers = False
        self._header_abs_deadline = None

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._cancel_header_timer()
        finally:
            super().connection_lost(exc)

    def _start_header_deadline(self) -> None:
        header_cap = min(ABSOLUTE_REQUEST_DEADLINE, 4.0)
        self._header_abs_deadline = time.monotonic() + header_cap
        self._awaiting_headers = True
        self._schedule_next_header_tick()

    def _schedule_next_header_tick(self) -> None:
        self._cancel_header_timer()
        if not self._awaiting_headers or self._header_abs_deadline is None:
            return
        remaining = max(0.0, self._header_abs_deadline - time.monotonic())
        if remaining <= 0.0:
            self._abort_header_timeout()
            return
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        self._header_timer = self.loop.call_later(timeout, self._on_header_timeout)

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if not self._awaiting_headers:
            return
        # Check if request headers have completed in the meantime
        if getattr(self, "cycle", None) is not None:
            self._awaiting_headers = False
            return
        self._abort_header_timeout()

    def _abort_header_timeout(self) -> None:
        self._cancel_header_timer()
        self._awaiting_headers = False
        try:
            if self.transport is not None and not self.transport.is_closing():
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Content-Type: text/plain; charset=utf-8\r\n"
                    b"Content-Length: 15\r\n"
                    b"Connection: close\r\n\r\n"
                    b"Request Timeout"
                )
                self.transport.close()
        except OSError as exc:
            logger.debug("Transport close error during header timeout: %s", exc)


# ---------------------------------------------------------------------------
# ASGI Concurrency & Backpressure Middleware
# ---------------------------------------------------------------------------


class ConcurrencyLimitMiddleware:
    """Enforces global in-process semaphore and IPC slot bounds with fast-reject 503."""

    def __init__(self, app: Any, ipc_limiter: IPCSlotLimiter | None = None) -> None:
        self.app = app
        self._semaphore = asyncio.BoundedSemaphore(MAX_CONCURRENCY)
        self._ipc_limiter = ipc_limiter

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        acquired_sem = False
        ipc_handle: tuple[int, int] | None = None
        try:
            try:
                await asyncio.wait_for(
                    self._semaphore.acquire(), timeout=POOL_ACQUIRE_TIMEOUT
                )
                acquired_sem = True
            except asyncio.TimeoutError:
                await self._send_503(send)
                return

            if self._ipc_limiter is not None:
                ipc_handle = self._ipc_limiter.acquire_with_fd()
                if ipc_handle is None:
                    await self._send_503(send)
                    return

            await self.app(scope, receive, send)
        finally:
            if ipc_handle is not None:
                IPCSlotLimiter.release_fd(ipc_handle[0], ipc_handle[1])
            if acquired_sem:
                self._semaphore.release()

    @staticmethod
    async def _send_503(send: Any) -> None:
        body = b"Service Unavailable"
        await send(
            {
                "type": "http.response.start",
                "status": 503,
                "headers": [
                    (b"content-type", b"text/plain; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"connection", b"close"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})


# ---------------------------------------------------------------------------
# SQLite Database Layer
# ---------------------------------------------------------------------------


def _open_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    return conn


def init_db(db_path: str) -> None:
    """Initialize SQLite WAL mode, schema, and baseline accounts if empty."""
    conn = _open_db(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    id INTEGER PRIMARY KEY,
                    balance INTEGER NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    status_code INTEGER NOT NULL,
                    response_body TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )
            row = conn.execute("SELECT COUNT(*) FROM accounts;").fetchone()
            if row is not None and row[0] == 0:
                conn.executemany(
                    "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                    [(1, 1000), (2, 1000), (3, 1000)],
                )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def db_get_accounts(db_path: str) -> list[dict[str, int]]:
    """Return all accounts ordered by id."""
    conn = _open_db(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


def db_execute_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    """Execute an atomic transfer with optional idempotency deduplication."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            if idempotency_key:
                existing = conn.execute(
                    "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                    (idempotency_key,),
                ).fetchone()
                if existing is not None:
                    conn.execute("ROLLBACK;")
                    return int(existing[0]), str(existing[1])

            from_row = conn.execute(
                "SELECT id FROM accounts WHERE id = ?;", (from_id,)
            ).fetchone()
            to_row = conn.execute(
                "SELECT id FROM accounts WHERE id = ?;", (to_id,)
            ).fetchone()
            if from_row is None or to_row is None:
                conn.execute("ROLLBACK;")
                return 404, json.dumps({"error": "Account not found"})

            debit_cur = conn.execute(
                "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                (amount, from_id, amount),
            )
            if debit_cur.rowcount != 1:
                conn.execute("ROLLBACK;")
                return 409, json.dumps({"error": "Insufficient funds"})

            credit_cur = conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                (amount, to_id),
            )
            if credit_cur.rowcount != 1:
                conn.execute("ROLLBACK;")
                return 404, json.dumps({"error": "Destination account not found"})

            body = json.dumps(
                {
                    "status": "ok",
                    "from_id": from_id,
                    "to_id": to_id,
                    "amount": amount,
                }
            )
            if idempotency_key:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, status_code, response_body, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (idempotency_key, 200, body, time.time()),
                )

            conn.execute("COMMIT;")
            return 200, body
        except sqlite3.OperationalError:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error as rb_exc:
                logger.debug("Rollback failed after OperationalError: %s", rb_exc)
            return 503, json.dumps({"error": "Database busy"})
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error as rb_exc:
                logger.debug("Rollback failed after exception: %s", rb_exc)
            raise
    finally:
        conn.close()


def db_execute_import_file(db_path: str, temp_file: Any, count: int) -> tuple[int, str]:
    """Apply all validated transfers from temp_file in a single atomic transaction."""
    temp_file.seek(0)
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            while True:
                raw = temp_file.read(RECORD_STRUCT.size)
                if not raw:
                    break
                from_id, to_id, amount = RECORD_STRUCT.unpack(raw)

                from_row = conn.execute(
                    "SELECT id FROM accounts WHERE id = ?;", (from_id,)
                ).fetchone()
                to_row = conn.execute(
                    "SELECT id FROM accounts WHERE id = ?;", (to_id,)
                ).fetchone()
                if from_row is None or to_row is None:
                    conn.execute("ROLLBACK;")
                    return 404, json.dumps({"error": "Account not found"})

                debit_cur = conn.execute(
                    "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                    (amount, from_id, amount),
                )
                if debit_cur.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    return 409, json.dumps({"error": "Insufficient funds"})

                credit_cur = conn.execute(
                    "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                    (amount, to_id),
                )
                if credit_cur.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    return 404, json.dumps({"error": "Destination account not found"})

            conn.execute("COMMIT;")
            return 200, json.dumps({"status": "ok", "imported": count})
        except sqlite3.OperationalError:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error as rb_exc:
                logger.debug("Rollback failed after OperationalError: %s", rb_exc)
            return 503, json.dumps({"error": "Database busy"})
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error as rb_exc:
                logger.debug("Rollback failed after exception: %s", rb_exc)
            raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Bounded Streaming Helpers
# ---------------------------------------------------------------------------


def _check_declared_content_length(request: Request) -> None:
    raw_len = request.headers.get("content-length")
    if raw_len is None:
        return
    try:
        declared = int(raw_len)
    except ValueError as exc:
        raise BoundedStreamError(400, "Invalid Content-Length") from exc
    if declared < 0:
        raise BoundedStreamError(400, "Invalid Content-Length")
    if declared > MAX_INGRESS_BYTES:
        raise BoundedStreamError(413, "Payload Too Large")


async def _drain_stream_bounded(receive: Any, deadline: float) -> None:
    """Discard unread stream chunks in constant memory until EOF or short drain deadline."""
    drain_end = min(deadline, time.monotonic() + 1.0)
    while True:
        remaining = drain_end - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            message = await asyncio.wait_for(
                receive(), timeout=min(TRANSPORT_READ_DEADLINE, remaining)
            )
        except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
            break
        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request" and not message.get("more_body", False):
            break


async def read_bounded_body(request: Request) -> bytes:
    """Read a small bounded request body with monotonic dual deadlines and size cap."""
    _check_declared_content_length(request)

    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    buf = bytearray()
    bytes_read = 0
    receive = request._receive

    while True:
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            raise BoundedStreamError(408, "Request Timeout")
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            message = await asyncio.wait_for(receive(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise BoundedStreamError(408, "Request Timeout") from exc
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            raise BoundedStreamError(400, "Client disconnected") from exc

        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            raise BoundedStreamError(400, "Client disconnected")
        if msg_type != "http.request":
            continue

        chunk: bytes = message.get("body", b"")
        if chunk:
            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                if message.get("more_body", False):
                    await _drain_stream_bounded(receive, deadline)
                raise BoundedStreamError(413, "Payload Too Large")
            buf.extend(chunk)

        if not message.get("more_body", False):
            break

    return bytes(buf)


def _parse_csv_line(raw_line: bytes, line_index: int) -> tuple[int, int, int] | None:
    """Parse and validate a single CSV line 'from_id,to_id,amount'."""
    try:
        text = raw_line.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise BoundedStreamError(400, "Invalid UTF-8 in CSV") from exc

    if not text:
        return None
    if line_index == 0 and text.lower().replace(" ", "") == "from_id,to_id,amount":
        return None

    parts = text.split(",")
    if len(parts) != 3:
        raise BoundedStreamError(400, "Malformed CSV line")
    try:
        from_id = int(parts[0].strip())
        to_id = int(parts[1].strip())
        amount = int(parts[2].strip())
    except ValueError as exc:
        raise BoundedStreamError(400, "Non-integer CSV field") from exc

    if amount <= 0 or from_id == to_id:
        raise BoundedStreamError(400, "Invalid transfer parameters in CSV")
    return from_id, to_id, amount


async def stream_csv_to_temp(request: Request, temp_file: Any) -> int:
    """Stream, byte-count, and incrementally validate CSV lines into temp_file."""
    _check_declared_content_length(request)

    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    bytes_read = 0
    line_buf = bytearray()
    line_index = 0
    record_count = 0
    receive = request._receive

    while True:
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            raise BoundedStreamError(408, "Request Timeout")
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            message = await asyncio.wait_for(receive(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise BoundedStreamError(408, "Request Timeout") from exc
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            raise BoundedStreamError(400, "Client disconnected") from exc

        msg_type = message.get("type")
        if msg_type == "http.disconnect":
            raise BoundedStreamError(400, "Client disconnected")
        if msg_type != "http.request":
            continue

        chunk: bytes = message.get("body", b"")
        if chunk:
            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                if message.get("more_body", False):
                    await _drain_stream_bounded(receive, deadline)
                raise BoundedStreamError(413, "Payload Too Large")

            # Process chunk incrementally in bounded slices
            offset = 0
            chunk_len = len(chunk)
            while offset < chunk_len:
                nl_pos = chunk.find(b"\n", offset)
                if nl_pos == -1:
                    if len(line_buf) + (chunk_len - offset) > MAX_CSV_LINE_BYTES:
                        raise BoundedStreamError(400, "CSV line exceeds maximum length")
                    line_buf.extend(chunk[offset:])
                    break
                segment = chunk[offset:nl_pos]
                if len(line_buf) + len(segment) > MAX_CSV_LINE_BYTES:
                    raise BoundedStreamError(400, "CSV line exceeds maximum length")
                line_buf.extend(segment)
                parsed = _parse_csv_line(bytes(line_buf), line_index)
                line_buf.clear()
                line_index += 1
                if parsed is not None:
                    temp_file.write(RECORD_STRUCT.pack(*parsed))
                    record_count += 1
                offset = nl_pos + 1

        if not message.get("more_body", False):
            break

    if line_buf:
        parsed = _parse_csv_line(bytes(line_buf), line_index)
        line_buf.clear()
        if parsed is not None:
            temp_file.write(RECORD_STRUCT.pack(*parsed))
            record_count += 1

    return record_count


# ---------------------------------------------------------------------------
# Route Handlers
# ---------------------------------------------------------------------------


def create_app(db_path: str) -> Any:
    """Build the Starlette ASGI application wrapped with concurrency bounds."""

    async def get_accounts(request: Request) -> Response:
        try:
            accounts = await asyncio.to_thread(db_get_accounts, db_path)
            return JSONResponse(accounts, status_code=200)
        except sqlite3.OperationalError:
            return JSONResponse({"error": "Database busy"}, status_code=503)

    async def post_transfer(request: Request) -> Response:
        try:
            raw_body = await read_bounded_body(request)
        except BoundedStreamError as exc:
            headers = {"Connection": "close"} if exc.status_code in (408, 413) else None
            return PlainTextResponse(
                exc.message, status_code=exc.status_code, headers=headers
            )

        try:
            payload = json.loads(raw_body)
        except (ValueError, UnicodeDecodeError):
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)

        if not isinstance(payload, dict):
            return JSONResponse({"error": "JSON object required"}, status_code=400)

        from_id = payload.get("from_id")
        to_id = payload.get("to_id")
        amount = payload.get("amount")

        if (
            not isinstance(from_id, int)
            or isinstance(from_id, bool)
            or not isinstance(to_id, int)
            or isinstance(to_id, bool)
            or not isinstance(amount, int)
            or isinstance(amount, bool)
            or amount <= 0
            or from_id == to_id
        ):
            return JSONResponse({"error": "Invalid transfer fields"}, status_code=400)

        idempotency_key = request.headers.get("idempotency-key")
        if idempotency_key is not None:
            idempotency_key = idempotency_key.strip() or None

        status_code, body_str = await asyncio.to_thread(
            db_execute_transfer, db_path, from_id, to_id, amount, idempotency_key
        )
        return Response(
            content=body_str, status_code=status_code, media_type="application/json"
        )

    async def post_import(request: Request) -> Response:
        temp_file = tempfile.TemporaryFile()
        try:
            try:
                count = await stream_csv_to_temp(request, temp_file)
            except BoundedStreamError as exc:
                headers = (
                    {"Connection": "close"} if exc.status_code in (408, 413) else None
                )
                return PlainTextResponse(
                    exc.message, status_code=exc.status_code, headers=headers
                )

            status_code, body_str = await asyncio.to_thread(
                db_execute_import_file, db_path, temp_file, count
            )
            return Response(
                content=body_str, status_code=status_code, media_type="application/json"
            )
        finally:
            try:
                temp_file.close()
            except OSError as exc:
                logger.debug("Temp file close error: %s", exc)

    routes = [
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]

    starlette_app = Starlette(routes=routes)
    ipc_limiter = IPCSlotLimiter(db_path=db_path, max_slots=MAX_CONCURRENCY)
    return ConcurrencyLimitMiddleware(starlette_app, ipc_limiter=ipc_limiter)


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer Service"
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="TCP port to bind on 127.0.0.1 (default: 8000)",
    )
    parser.add_argument(
        "--db",
        type=str,
        default="wallet.db",
        help="Filesystem path to SQLite database (default: wallet.db)",
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args(sys.argv[1:])
    init_db(args.db)
    app = create_app(args.db)
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
