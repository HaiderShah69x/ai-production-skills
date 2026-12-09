"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import time
from typing import Any

import h11
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

DEFAULT_MAX_INGRESS_BYTES = 2 * 1024 * 1024  # 2,097,152 bytes (2 MiB)
DEFAULT_STREAM_CHUNK_BYTES = 65536
DEFAULT_MAX_LINE_BYTES = 4096
DEFAULT_MAX_CONCURRENCY = 128
DEFAULT_SOCKET_BACKLOG = 128
DEFAULT_TRANSPORT_READ_DEADLINE = 3.0
DEFAULT_HEADER_DEADLINE = 3.5
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 15.0
DEFAULT_DRAIN_DEADLINE = 0.5
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES)))
MAX_LINE_BYTES = int(os.getenv("MAX_LINE_BYTES", str(DEFAULT_MAX_LINE_BYTES)))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY)))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG)))
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_TRANSPORT_READ_DEADLINE))
)
HEADER_DEADLINE = float(os.getenv("HEADER_DEADLINE", str(DEFAULT_HEADER_DEADLINE)))
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABSOLUTE_REQUEST_DEADLINE))
)
SQLITE_BUSY_TIMEOUT_MS = int(
    os.getenv("SQLITE_BUSY_TIMEOUT_MS", str(DEFAULT_SQLITE_BUSY_TIMEOUT_MS))
)

DB_PATH = "wallet.db"
_ACTIVE_CONNECTIONS = 0


class PayloadTooLargeError(Exception):
    """Raised when request ingress exceeds MAX_INGRESS_BYTES."""


class RequestTimeoutError(Exception):
    """Raised when a monotonic read or request deadline expires."""


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects before completing the request."""


class BadRequestError(Exception):
    """Raised when request syntax or parameters are invalid."""


class NotFoundError(Exception):
    """Raised when a referenced account does not exist."""


class InsufficientFundsError(Exception):
    """Raised when an account has insufficient balance for a debit."""


def _open_db(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection configured for WAL concurrency and explicit transactions."""
    conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(db_path: str) -> None:
    """Initialize schema without overwriting any pre-existing account rows."""
    conn = _open_db(db_path)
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
        row = conn.execute("SELECT COUNT(*) FROM accounts;").fetchone()
        if row is not None and row[0] == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
        conn.execute("COMMIT;")
    except Exception:
        _safe_rollback(conn)
        raise
    finally:
        conn.close()


def _safe_rollback(conn: sqlite3.Connection) -> None:
    """Roll back an active SQLite transaction if one is open."""
    try:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
    except sqlite3.Error:
        pass


def _is_strict_int(value: Any) -> bool:
    """Return True only for genuine integers (excluding booleans)."""
    return isinstance(value, int) and not isinstance(value, bool)


def _execute_transfer_in_tx(
    conn: sqlite3.Connection, from_id: int, to_id: int, amount: int
) -> None:
    """Execute a single atomic debit/credit inside an already-open transaction."""
    if amount <= 0 or from_id == to_id:
        raise BadRequestError("amount must be positive and from_id != to_id")

    src_row = conn.execute(
        "SELECT balance FROM accounts WHERE id = ?;", (from_id,)
    ).fetchone()
    if src_row is None:
        raise NotFoundError(f"source account {from_id} not found")

    dst_row = conn.execute(
        "SELECT 1 FROM accounts WHERE id = ?;", (to_id,)
    ).fetchone()
    if dst_row is None:
        raise NotFoundError(f"destination account {to_id} not found")

    cur = conn.execute(
        "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
        (amount, from_id, amount),
    )
    if cur.rowcount != 1:
        raise InsufficientFundsError("insufficient funds")

    cur = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
        (amount, to_id),
    )
    if cur.rowcount != 1:
        raise NotFoundError(f"destination account {to_id} not found")


def _fetch_accounts(db_path: str) -> list[dict[str, int]]:
    """Query all accounts ordered by id."""
    conn = _open_db(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


def _perform_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    """Run an atomic transfer with optional idempotency key deduplication."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        if idempotency_key:
            cached = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if cached is not None:
                conn.execute("COMMIT;")
                return int(cached[0]), str(cached[1])

        _execute_transfer_in_tx(conn, from_id, to_id, amount)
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
    except Exception:
        _safe_rollback(conn)
        raise
    finally:
        conn.close()


def _parse_content_length(request: Request) -> int | None:
    """Parse and validate Content-Length header if present."""
    raw = request.headers.get("content-length")
    if raw is None:
        return None
    try:
        val = int(raw.strip())
    except ValueError as exc:
        raise BadRequestError("invalid Content-Length header") from exc
    if val < 0:
        raise BadRequestError("negative Content-Length header")
    return val


async def _receive_with_deadlines(
    receive: Any, abs_deadline: float
) -> dict[str, Any]:
    """Receive one ASGI HTTP message bounded by idle and absolute monotonic deadlines."""
    remaining = abs_deadline - time.monotonic()
    if remaining <= 0.0:
        raise RequestTimeoutError("absolute request deadline exceeded")
    timeout = min(TRANSPORT_READ_DEADLINE, remaining)
    try:
        message = await asyncio.wait_for(receive(), timeout=timeout)
    except asyncio.TimeoutError as exc:
        raise RequestTimeoutError("body read deadline exceeded") from exc
    if message.get("type") == "http.disconnect":
        raise ClientDisconnectedError("client disconnected")
    return message


async def _drain_stream(receive: Any) -> None:
    """Discard remaining incoming chunks in constant memory up to a short drain deadline."""
    drain_end = time.monotonic() + DEFAULT_DRAIN_DEADLINE
    while True:
        remaining = drain_end - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (asyncio.TimeoutError, Exception):
            break
        if msg.get("type") == "http.disconnect" or not msg.get("more_body", False):
            break


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read a bounded request body with upfront Content-Length and streaming checks."""
    declared = _parse_content_length(request)
    if declared is not None and declared > max_bytes:
        raise PayloadTooLargeError("Content-Length exceeds limit")

    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    buf = bytearray()
    bytes_read = 0
    receive = request.receive

    while True:
        msg = await _receive_with_deadlines(receive, abs_deadline)
        chunk = msg.get("body", b"")
        if chunk:
            if bytes_read + len(chunk) > max_bytes:
                if msg.get("more_body", False):
                    await _drain_stream(receive)
                raise PayloadTooLargeError("streamed body exceeds limit")
            bytes_read += len(chunk)
            buf.extend(chunk)
        if not msg.get("more_body", False):
            break

    return bytes(buf)


def _parse_csv_line(raw_line: str) -> tuple[int, int, int]:
    """Parse one CSV line formatted as from_id,to_id,amount."""
    parts = raw_line.split(",")
    if len(parts) != 3:
        raise BadRequestError("invalid CSV line format")
    try:
        from_id = int(parts[0].strip())
        to_id = int(parts[1].strip())
        amount = int(parts[2].strip())
    except ValueError as exc:
        raise BadRequestError("non-integer CSV field") from exc
    if amount <= 0 or from_id == to_id:
        raise BadRequestError("invalid transfer values in CSV")
    return from_id, to_id, amount


def _apply_csv_lines(
    conn: sqlite3.Connection, lines: list[str], is_first_line: list[bool]
) -> int:
    """Validate and apply a batch of CSV lines inside the open import transaction."""
    applied = 0
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        if is_first_line[0]:
            is_first_line[0] = False
            if stripped.lower() == "from_id,to_id,amount":
                continue
        from_id, to_id, amount = _parse_csv_line(stripped)
        _execute_transfer_in_tx(conn, from_id, to_id, amount)
        applied += 1
    return applied


async def get_accounts(request: Request) -> Response:
    """Handle GET /accounts."""
    try:
        accounts = await asyncio.to_thread(_fetch_accounts, DB_PATH)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database_busy"},
            status_code=503,
            headers={"Connection": "close"},
        )


async def post_transfer(request: Request) -> Response:
    """Handle POST /transfer with atomic WAL transaction and Idempotency-Key support."""
    try:
        raw_body = await _read_bounded_body(request, MAX_INGRESS_BYTES)
    except PayloadTooLargeError:
        return JSONResponse(
            {"error": "payload_too_large"},
            status_code=413,
            headers={"Connection": "close"},
        )
    except RequestTimeoutError:
        return JSONResponse(
            {"error": "request_timeout"},
            status_code=408,
            headers={"Connection": "close"},
        )
    except ClientDisconnectedError:
        return JSONResponse({"error": "client_disconnected"}, status_code=400)
    except BadRequestError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse({"error": "invalid_json"}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"error": "invalid_payload"}, status_code=400)

    from_id = payload.get("from_id")
    to_id = payload.get("to_id")
    amount = payload.get("amount")

    if not (_is_strict_int(from_id) and _is_strict_int(to_id) and _is_strict_int(amount)):
        return JSONResponse({"error": "invalid_field_types"}, status_code=400)
    if amount <= 0 or from_id == to_id:
        return JSONResponse({"error": "invalid_transfer_parameters"}, status_code=400)

    idempotency_key = request.headers.get("idempotency-key")
    if idempotency_key is not None:
        idempotency_key = idempotency_key.strip() or None

    try:
        status_code, body = await asyncio.to_thread(
            _perform_transfer, DB_PATH, from_id, to_id, amount, idempotency_key
        )
        return Response(content=body, status_code=status_code, media_type="application/json")
    except NotFoundError as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)
    except InsufficientFundsError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    except BadRequestError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database_busy"},
            status_code=503,
            headers={"Connection": "close"},
        )


def _extract_lines_from_chunk(
    chunk: bytes, line_buffer: bytearray
) -> list[str]:
    """Split an incoming byte chunk into complete UTF-8 lines without unbounded buffering."""
    lines: list[str] = []
    start = 0
    while True:
        nl_idx = chunk.find(b"\n", start)
        if nl_idx == -1:
            rem = chunk[start:]
            if len(line_buffer) + len(rem) > MAX_LINE_BYTES:
                raise BadRequestError("CSV line exceeds maximum line length")
            line_buffer.extend(rem)
            break

        segment = chunk[start:nl_idx]
        if len(line_buffer) + len(segment) > MAX_LINE_BYTES:
            raise BadRequestError("CSV line exceeds maximum line length")
        if line_buffer:
            line_buffer.extend(segment)
            raw_line = bytes(line_buffer)
            line_buffer.clear()
        else:
            raw_line = segment

        try:
            lines.append(raw_line.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise BadRequestError("invalid UTF-8 in CSV") from exc
        start = nl_idx + 1
    return lines


async def post_import(request: Request) -> Response:
    """Handle POST /import with bounded streaming ingestion and atomic all-or-nothing commit."""
    try:
        declared = _parse_content_length(request)
    except BadRequestError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)

    if declared is not None and declared > MAX_INGRESS_BYTES:
        return JSONResponse(
            {"error": "payload_too_large"},
            status_code=413,
            headers={"Connection": "close"},
        )

    conn: sqlite3.Connection | None = None
    committed = False
    try:
        conn = await asyncio.to_thread(_open_db, DB_PATH)
        await asyncio.to_thread(conn.execute, "BEGIN IMMEDIATE;")

        abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        line_buffer = bytearray()
        bytes_read = 0
        imported_count = 0
        is_first_line = [True]
        receive = request.receive

        while True:
            msg = await _receive_with_deadlines(receive, abs_deadline)
            chunk = msg.get("body", b"")
            if chunk:
                if bytes_read + len(chunk) > MAX_INGRESS_BYTES:
                    await asyncio.to_thread(_safe_rollback, conn)
                    if msg.get("more_body", False):
                        await _drain_stream(receive)
                    return JSONResponse(
                        {"error": "payload_too_large"},
                        status_code=413,
                        headers={"Connection": "close"},
                    )
                bytes_read += len(chunk)
                lines = _extract_lines_from_chunk(chunk, line_buffer)
                if lines:
                    imported_count += await asyncio.to_thread(
                        _apply_csv_lines, conn, lines, is_first_line
                    )

            if not msg.get("more_body", False):
                break

        if line_buffer:
            try:
                final_line = bytes(line_buffer).decode("utf-8")
            except UnicodeDecodeError as exc:
                raise BadRequestError("invalid UTF-8 in CSV") from exc
            line_buffer.clear()
            imported_count += await asyncio.to_thread(
                _apply_csv_lines, conn, [final_line], is_first_line
            )

        await asyncio.to_thread(conn.execute, "COMMIT;")
        committed = True
        return JSONResponse({"status": "ok", "imported": imported_count}, status_code=200)

    except RequestTimeoutError:
        return JSONResponse(
            {"error": "request_timeout"},
            status_code=408,
            headers={"Connection": "close"},
        )
    except ClientDisconnectedError:
        return JSONResponse({"error": "client_disconnected"}, status_code=400)
    except BadRequestError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    except NotFoundError as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)
    except InsufficientFundsError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database_busy"},
            status_code=503,
            headers={"Connection": "close"},
        )
    finally:
        if conn is not None:
            try:
                if not committed:
                    await asyncio.to_thread(_safe_rollback, conn)
            finally:
                await asyncio.to_thread(conn.close)


class BoundedH11Protocol(H11Protocol):
    """Uvicorn H11Protocol enforcing MAX_CONCURRENCY and monotonic header deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._acquired_slot = False
        self._header_timer: asyncio.TimerHandle | None = None
        self._header_deadline = 0.0
        self._header_complete = False

    def connection_made(self, transport: asyncio.Transport) -> None:
        global _ACTIVE_CONNECTIONS
        if _ACTIVE_CONNECTIONS >= MAX_CONCURRENCY:
            self.transport = transport
            try:
                payload = b'{"error":"server_busy"}\n'
                resp = (
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Connection: close\r\n"
                    + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
                    + payload
                )
                transport.write(resp)
            finally:
                transport.close()
            return

        _ACTIVE_CONNECTIONS += 1
        self._acquired_slot = True
        super().connection_made(transport)
        self._start_header_deadline()

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _start_header_deadline(self) -> None:
        self._cancel_header_timer()
        now = time.monotonic()
        self._header_deadline = now + HEADER_DEADLINE
        self._header_complete = False
        self._arm_header_timer(now)

    def _arm_header_timer(self, now: float) -> None:
        self._cancel_header_timer()
        remaining = max(0.0, self._header_deadline - now)
        delay = min(TRANSPORT_READ_DEADLINE, remaining)
        self._header_timer = self.loop.call_later(delay, self._on_header_timeout)

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self._header_complete or self.transport.is_closing():
            return
        try:
            payload = b'{"error":"header_timeout"}\n'
            resp = (
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n"
                + f"Content-Length: {len(payload)}\r\n\r\n".encode("ascii")
                + payload
            )
            self.transport.write(resp)
        finally:
            self.transport.close()

    def data_received(self, data: bytes) -> None:
        if not self._acquired_slot:
            return

        if self.cycle is None and not self._header_complete:
            now = time.monotonic()
            if self._header_deadline == 0.0:
                self._header_deadline = now + HEADER_DEADLINE
            if now >= self._header_deadline:
                self._on_header_timeout()
                return
            self._arm_header_timer(now)

        super().data_received(data)

        if self.cycle is not None and not self._header_complete:
            self._header_complete = True
            self._cancel_header_timer()

    def on_response_complete(self) -> None:
        super().on_response_complete()
        self._header_complete = False
        self._header_deadline = 0.0
        self._cancel_header_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        global _ACTIVE_CONNECTIONS
        self._cancel_header_timer()
        try:
            if self._acquired_slot:
                super().connection_lost(exc)
        finally:
            if self._acquired_slot:
                self._acquired_slot = False
                _ACTIVE_CONNECTIONS = max(0, _ACTIVE_CONNECTIONS - 1)


app = Starlette(
    routes=[
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
)


def main() -> None:
    """CLI entrypoint for the ledger service."""
    global DB_PATH
    parser = argparse.ArgumentParser(description="Multi-Account Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="TCP port on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="Path to SQLite DB")
    args = parser.parse_args()

    DB_PATH = args.db
    init_db(DB_PATH)

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        log_level="warning",
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
