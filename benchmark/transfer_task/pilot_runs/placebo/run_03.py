"""Multi-Account Ledger & Statement Importer ASGI service.

Implements the transfer_task contract using Starlette and Uvicorn with:
- Atomic SQLite WAL transactions (BEGIN IMMEDIATE + conditional UPDATE)
- Idempotency-Key deduplication within the same atomic transaction
- Bounded streaming ingress (2 MiB cap, early 413 rejection, constant-RAM CSV parsing)
- Transport-level HTTP header ingestion deadline (4.0s) and body read deadlines
- Global concurrency limiting and clean resource/rollback guarantees
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import struct
import tempfile
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

logger = logging.getLogger("transfer_task")

DEFAULT_MAX_INGRESS_BYTES: int = 2_097_152  # 2 MiB
DEFAULT_MAX_TRANSFER_BYTES: int = 65_536  # 64 KiB
DEFAULT_STREAM_CHUNK_BYTES: int = 65_536
DEFAULT_MAX_LINE_BYTES: int = 4_096
DEFAULT_HEADER_DEADLINE: float = 4.0
DEFAULT_TRANSPORT_READ_DEADLINE: float = 2.0
DEFAULT_ABSOLUTE_REQUEST_DEADLINE: float = 4.0
DEFAULT_DRAIN_DEADLINE: float = 0.25
DEFAULT_MAX_CONCURRENCY: int = 128
DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT: float = 0.1
DEFAULT_SOCKET_BACKLOG: int = 2048
DEFAULT_DB_BUSY_TIMEOUT_MS: int = 5000

MAX_INGRESS_BYTES: int = int(
    os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES))
)
MAX_TRANSFER_BYTES: int = int(
    os.getenv("MAX_TRANSFER_BYTES", str(DEFAULT_MAX_TRANSFER_BYTES))
)
STREAM_CHUNK_BYTES: int = int(
    os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES))
)
MAX_LINE_BYTES: int = int(
    os.getenv("MAX_LINE_BYTES", str(DEFAULT_MAX_LINE_BYTES))
)
HEADER_DEADLINE: float = float(
    os.getenv("HEADER_DEADLINE", str(DEFAULT_HEADER_DEADLINE))
)
TRANSPORT_READ_DEADLINE: float = float(
    os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_TRANSPORT_READ_DEADLINE))
)
ABSOLUTE_REQUEST_DEADLINE: float = float(
    os.getenv(
        "ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABSOLUTE_REQUEST_DEADLINE)
    )
)
DRAIN_DEADLINE: float = float(
    os.getenv("DRAIN_DEADLINE", str(DEFAULT_DRAIN_DEADLINE))
)
MAX_CONCURRENCY: int = int(
    os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY))
)
CONCURRENCY_ACQUIRE_TIMEOUT: float = float(
    os.getenv(
        "CONCURRENCY_ACQUIRE_TIMEOUT", str(DEFAULT_CONCURRENCY_ACQUIRE_TIMEOUT)
    )
)
SOCKET_BACKLOG: int = int(
    os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG))
)
DB_BUSY_TIMEOUT_MS: int = int(
    os.getenv("DB_BUSY_TIMEOUT_MS", str(DEFAULT_DB_BUSY_TIMEOUT_MS))
)

RECORD_STRUCT: struct.Struct = struct.Struct("<qqq")
BASELINE_ACCOUNTS: list[tuple[int, int]] = [
    (1, 1000),
    (2, 1000),
    (3, 1000),
]


class PayloadTooLargeError(Exception):
    """Raised when an incoming request body exceeds the configured byte cap."""


class RequestTimeoutError(Exception):
    """Raised when reading an incoming request body exceeds its deadline."""


class InvalidPayloadError(Exception):
    """Raised when an incoming request payload fails validation."""


class LedgerDomainError(Exception):
    """Raised when a transfer violates domain rules or account state."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing a strict header ingestion deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None

    def connection_made(self, transport: asyncio.Transport) -> None:
        """Arm the header ingestion deadline when a TCP connection opens."""
        super().connection_made(transport)
        self._arm_header_timer()

    def data_received(self, data: bytes) -> None:
        """Process incoming bytes and disarm header timer once request starts."""
        if self.cycle is None and self._header_timer is None:
            self._arm_header_timer()
        super().data_received(data)
        if self.cycle is not None:
            self._cancel_header_timer()

    def on_response_complete(self) -> None:
        """Reset header timer state on response completion."""
        self._cancel_header_timer()
        super().on_response_complete()

    def connection_lost(self, exc: Exception | None) -> None:
        """Cancel any pending header timer when the connection closes."""
        self._cancel_header_timer()
        super().connection_lost(exc)

    def _arm_header_timer(self) -> None:
        """Schedule connection termination if headers do not complete in time."""
        self._cancel_header_timer()
        self._header_timer = self.loop.call_later(
            HEADER_DEADLINE, self._on_header_timeout
        )

    def _cancel_header_timer(self) -> None:
        """Cancel the active header ingestion timer if present."""
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        """Terminate connections with incomplete or slow-drip HTTP headers."""
        self._header_timer = None
        if self.cycle is not None:
            return
        if self.transport is not None and not self.transport.is_closing():
            logger.warning(
                "Header ingestion deadline (%.2fs) exceeded for client=%s",
                HEADER_DEADLINE,
                self.client,
            )
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except OSError as exc:
                logger.debug("Error writing 408 timeout response: %s", exc)
            finally:
                self.transport.close()


def configure_logging() -> None:
    """Configure structured logging for the service."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


def open_db_connection(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection configured for concurrent WAL access."""
    conn = sqlite3.connect(
        db_path,
        timeout=DB_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={DB_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_database(db_path: str) -> None:
    """Initialize SQLite schema and seed baseline accounts if empty."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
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
        row = conn.execute("SELECT COUNT(*) AS cnt FROM accounts;").fetchone()
        if row is not None and int(row["cnt"]) == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                BASELINE_ACCOUNTS,
            )
        conn.execute("COMMIT;")
        logger.info("Initialized SQLite database at %s", db_path)
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback during init failed: %s", rb_exc)
        raise
    finally:
        conn.close()


def _is_strict_int(value: Any) -> bool:
    """Return True if value is an int and not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


def _error_response(
    status_code: int,
    detail: str,
    close_connection: bool = False,
) -> JSONResponse:
    """Build a JSON error response with optional Connection: close header."""
    headers: dict[str, str] = {}
    if close_connection:
        headers["Connection"] = "close"
    return JSONResponse(
        {"detail": detail}, status_code=status_code, headers=headers
    )


def _check_declared_content_length(request: Request, max_bytes: int) -> None:
    """Validate Content-Length header upfront before reading any body bytes."""
    raw_len = request.headers.get("content-length")
    if raw_len is None:
        return
    try:
        declared_len = int(raw_len)
    except ValueError as exc:
        raise InvalidPayloadError("Invalid Content-Length header") from exc
    if declared_len < 0:
        raise InvalidPayloadError("Negative Content-Length header")
    if declared_len > max_bytes:
        raise PayloadTooLargeError("Declared Content-Length exceeds limit")


async def _drain_stream_bounded(stream_iter: AsyncIterator[bytes]) -> None:
    """Drain remaining unread stream chunks in constant memory up to deadline."""
    drain_end = time.monotonic() + DRAIN_DEADLINE
    while True:
        remaining = drain_end - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(anext(stream_iter), timeout=remaining)
        except (StopAsyncIteration, ClientDisconnect, TimeoutError, OSError):
            break


async def _read_bounded_bytes(request: Request, max_bytes: int) -> bytes:
    """Read a bounded request body with per-read and absolute deadlines."""
    _check_declared_content_length(request, max_bytes)
    buf = bytearray()
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            raise RequestTimeoutError("Absolute request body deadline exceeded")
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(anext(stream_iter), timeout=timeout)
        except StopAsyncIteration:
            break
        except TimeoutError as exc:
            raise RequestTimeoutError("Request body read timed out") from exc
        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream_bounded(stream_iter)
            raise PayloadTooLargeError("Request body exceeds byte limit")
        buf.extend(chunk)
    return bytes(buf)


def _parse_csv_line(
    raw_line: bytes, line_number: int
) -> tuple[int, int, int] | None:
    """Parse and validate a single CSV line into (from_id, to_id, amount)."""
    try:
        text = raw_line.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise InvalidPayloadError("Invalid UTF-8 in CSV payload") from exc

    if not text:
        return None

    if (
        line_number == 1
        and text.lower().replace(" ", "") == "from_id,to_id,amount"
    ):
        return None

    parts = [part.strip() for part in text.split(",")]
    if len(parts) != 3:
        raise InvalidPayloadError(
            f"Malformed CSV line {line_number}: expected 3 columns"
        )
    try:
        from_id = int(parts[0])
        to_id = int(parts[1])
        amount = int(parts[2])
    except ValueError as exc:
        raise InvalidPayloadError(
            f"Non-integer value on CSV line {line_number}"
        ) from exc

    if amount <= 0:
        raise InvalidPayloadError(
            f"Amount must be positive on CSV line {line_number}"
        )
    if from_id == to_id:
        raise InvalidPayloadError(
            f"from_id and to_id must differ on CSV line {line_number}"
        )
    return (from_id, to_id, amount)


async def _stream_csv_to_temp_file(
    request: Request,
    max_bytes: int,
    temp_file: tempfile.SpooledTemporaryFile[bytes] | Any,
) -> int:
    """Stream, byte-count, and validate CSV lines incrementally into temp_file."""
    _check_declared_content_length(request, max_bytes)
    bytes_read = 0
    line_number = 0
    record_count = 0
    line_buffer = bytearray()
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            raise RequestTimeoutError("Absolute request body deadline exceeded")
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(anext(stream_iter), timeout=timeout)
        except StopAsyncIteration:
            break
        except TimeoutError as exc:
            raise RequestTimeoutError("Request body read timed out") from exc

        if not chunk:
            continue

        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream_bounded(stream_iter)
            raise PayloadTooLargeError("Streaming payload exceeds 2 MiB limit")

        start = 0
        while True:
            nl_idx = chunk.find(b"\n", start)
            if nl_idx == -1:
                tail = chunk[start:]
                if len(line_buffer) + len(tail) > MAX_LINE_BYTES:
                    raise InvalidPayloadError("CSV line exceeds maximum length")
                line_buffer.extend(tail)
                break

            segment = chunk[start:nl_idx]
            if len(line_buffer) + len(segment) > MAX_LINE_BYTES:
                raise InvalidPayloadError("CSV line exceeds maximum length")
            line_buffer.extend(segment)
            line_number += 1
            parsed = _parse_csv_line(bytes(line_buffer), line_number)
            line_buffer.clear()
            if parsed is not None:
                temp_file.write(RECORD_STRUCT.pack(*parsed))
                record_count += 1
            start = nl_idx + 1

    if line_buffer:
        line_number += 1
        parsed = _parse_csv_line(bytes(line_buffer), line_number)
        line_buffer.clear()
        if parsed is not None:
            temp_file.write(RECORD_STRUCT.pack(*parsed))
            record_count += 1

    return record_count


def _db_list_accounts(db_path: str) -> list[dict[str, int]]:
    """Fetch all accounts ordered by id."""
    conn = open_db_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [
            {"id": int(row["id"]), "balance": int(row["balance"])}
            for row in rows
        ]
    finally:
        conn.close()


def _apply_single_transfer(
    conn: sqlite3.Connection, from_id: int, to_id: int, amount: int
) -> None:
    """Execute one atomic debit/credit pair inside an active transaction."""
    existing = conn.execute(
        "SELECT id FROM accounts WHERE id IN (?, ?);",
        (from_id, to_id),
    ).fetchall()
    existing_ids = {int(row["id"]) for row in existing}
    if from_id not in existing_ids:
        raise LedgerDomainError(404, f"Source account {from_id} not found")
    if to_id not in existing_ids:
        raise LedgerDomainError(404, f"Destination account {to_id} not found")

    debit_cur = conn.execute(
        "UPDATE accounts SET balance = balance - ? "
        "WHERE id = ? AND balance >= ?;",
        (amount, from_id, amount),
    )
    if debit_cur.rowcount != 1:
        raise LedgerDomainError(
            409, f"Insufficient funds in account {from_id}"
        )

    credit_cur = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
        (amount, to_id),
    )
    if credit_cur.rowcount != 1:
        raise LedgerDomainError(404, f"Destination account {to_id} not found")


def _db_execute_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    """Execute a transfer with optional Idempotency-Key in one transaction."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        if idempotency_key:
            cached = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys "
                "WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if cached is not None:
                conn.execute("ROLLBACK;")
                return int(cached["status_code"]), str(cached["response_body"])

        _apply_single_transfer(conn, from_id, to_id, amount)

        payload = json.dumps(
            {
                "status": "ok",
                "from_id": from_id,
                "to_id": to_id,
                "amount": amount,
            }
        )
        if idempotency_key:
            conn.execute(
                "INSERT INTO idempotency_keys "
                "(key, status_code, response_body, created_at) "
                "VALUES (?, ?, ?, ?);",
                (idempotency_key, 200, payload, time.time()),
            )
        conn.execute("COMMIT;")
        return 200, payload
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback during transfer failed: %s", rb_exc)
        raise
    finally:
        conn.close()


def _db_apply_import_file(db_path: str, temp_file: Any) -> int:
    """Apply all validated transfers from temp_file in one atomic transaction."""
    temp_file.seek(0)
    conn = open_db_connection(db_path)
    applied = 0
    batch_bytes = RECORD_STRUCT.size * 256
    try:
        conn.execute("BEGIN IMMEDIATE;")
        while True:
            chunk = temp_file.read(batch_bytes)
            if not chunk:
                break
            for from_id, to_id, amount in RECORD_STRUCT.iter_unpack(chunk):
                _apply_single_transfer(conn, from_id, to_id, amount)
                applied += 1
        conn.execute("COMMIT;")
        return applied
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_exc:
            logger.debug("Rollback during import failed: %s", rb_exc)
        raise
    finally:
        conn.close()


async def handle_get_accounts(request: Request) -> Response:
    """Handle GET /accounts."""
    semaphore: asyncio.Semaphore = request.app.state.semaphore
    try:
        await asyncio.wait_for(
            semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT
        )
    except TimeoutError:
        return _error_response(
            503, "Server concurrency limit reached", close_connection=True
        )

    try:
        db_path: str = request.app.state.db_path
        accounts = await run_in_threadpool(_db_list_accounts, db_path)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError as exc:
        logger.warning("SQLite busy/locked on GET /accounts: %s", exc)
        return _error_response(503, "Database temporarily busy")
    finally:
        semaphore.release()


async def handle_post_transfer(request: Request) -> Response:
    """Handle POST /transfer with atomic debit/credit and idempotency."""
    semaphore: asyncio.Semaphore = request.app.state.semaphore
    try:
        await asyncio.wait_for(
            semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT
        )
    except TimeoutError:
        return _error_response(
            503, "Server concurrency limit reached", close_connection=True
        )

    try:
        try:
            raw_body = await _read_bounded_bytes(request, MAX_TRANSFER_BYTES)
        except PayloadTooLargeError as exc:
            return _error_response(413, str(exc), close_connection=True)
        except RequestTimeoutError as exc:
            return _error_response(408, str(exc), close_connection=True)
        except InvalidPayloadError as exc:
            return _error_response(400, str(exc), close_connection=True)
        except ClientDisconnect:
            return _error_response(400, "Client disconnected", close_connection=True)

        try:
            data = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return _error_response(400, "Invalid JSON body")

        if not isinstance(data, dict):
            return _error_response(400, "JSON body must be an object")

        from_id = data.get("from_id")
        to_id = data.get("to_id")
        amount = data.get("amount")

        if not (
            _is_strict_int(from_id)
            and _is_strict_int(to_id)
            and _is_strict_int(amount)
        ):
            return _error_response(
                400, "from_id, to_id, and amount must be integers"
            )
        if amount <= 0:
            return _error_response(400, "amount must be positive")
        if from_id == to_id:
            return _error_response(400, "from_id and to_id must differ")

        idempotency_key = request.headers.get("idempotency-key")
        if idempotency_key is not None:
            idempotency_key = idempotency_key.strip() or None

        db_path: str = request.app.state.db_path
        try:
            status_code, body = await run_in_threadpool(
                _db_execute_transfer,
                db_path,
                from_id,
                to_id,
                amount,
                idempotency_key,
            )
            return Response(
                content=body,
                status_code=status_code,
                media_type="application/json",
            )
        except LedgerDomainError as exc:
            return _error_response(exc.status_code, exc.detail)
        except sqlite3.OperationalError as exc:
            logger.warning("SQLite contention on POST /transfer: %s", exc)
            return _error_response(503, "Database temporarily busy")
    finally:
        semaphore.release()


async def handle_post_import(request: Request) -> Response:
    """Handle POST /import with bounded streaming and atomic rollback."""
    semaphore: asyncio.Semaphore = request.app.state.semaphore
    try:
        await asyncio.wait_for(
            semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT
        )
    except TimeoutError:
        return _error_response(
            503, "Server concurrency limit reached", close_connection=True
        )

    temp_file = tempfile.TemporaryFile()
    try:
        try:
            await _stream_csv_to_temp_file(
                request, MAX_INGRESS_BYTES, temp_file
            )
        except PayloadTooLargeError as exc:
            return _error_response(413, str(exc), close_connection=True)
        except RequestTimeoutError as exc:
            return _error_response(408, str(exc), close_connection=True)
        except InvalidPayloadError as exc:
            return _error_response(400, str(exc), close_connection=True)
        except ClientDisconnect:
            logger.info("Client disconnected during POST /import; zero changes committed")
            return _error_response(400, "Client disconnected", close_connection=True)

        db_path: str = request.app.state.db_path
        try:
            imported_count = await run_in_threadpool(
                _db_apply_import_file, db_path, temp_file
            )
            return JSONResponse(
                {"status": "ok", "imported": imported_count}, status_code=200
            )
        except LedgerDomainError as exc:
            return _error_response(exc.status_code, exc.detail)
        except sqlite3.OperationalError as exc:
            logger.warning("SQLite contention on POST /import: %s", exc)
            return _error_response(503, "Database temporarily busy")
    finally:
        temp_file.close()
        semaphore.release()


def create_app(db_path: str) -> Starlette:
    """Create and configure the Starlette ASGI application."""

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        init_database(db_path)
        app.state.db_path = db_path
        app.state.semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
        yield

    routes = [
        Route("/accounts", handle_get_accounts, methods=["GET"]),
        Route("/transfer", handle_post_transfer, methods=["POST"]),
        Route("/import", handle_post_import, methods=["POST"]),
    ]
    return Starlette(routes=routes, lifespan=lifespan)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for the ASGI server."""
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer ASGI service"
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
        help="Filesystem path to SQLite database file (default: wallet.db)",
    )
    return parser.parse_args()


def main() -> None:
    """Entrypoint for running the Uvicorn ASGI server."""
    configure_logging()
    args = parse_args()
    init_database(args.db)
    app = create_app(args.db)
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        limit_concurrency=MAX_CONCURRENCY,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=5,
        log_level="info",
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
