"""Multi-Account Ledger & Statement Importer ASGI service."""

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
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import h11
import uvicorn
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.config import Config
from uvicorn.protocols.http.h11_impl import H11Protocol
from uvicorn.server import ServerState

logger = logging.getLogger("transfer_task")

DEFAULT_MAX_INGRESS_BYTES: int = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES: int = 65_536
DEFAULT_MAX_TRANSFER_BYTES: int = 65_536
DEFAULT_MAX_LINE_BYTES: int = 4_096
DEFAULT_HEADER_TIMEOUT_SECONDS: float = 4.0
DEFAULT_READ_DEADLINE_SECONDS: float = 4.0
DEFAULT_ABS_DEADLINE_SECONDS: float = 15.0
DEFAULT_DRAIN_DEADLINE_SECONDS: float = 0.5
DEFAULT_MAX_CONCURRENCY: int = 128
DEFAULT_SOCKET_BACKLOG: int = 128
DEFAULT_BUSY_TIMEOUT_MS: int = 5_000

MAX_INGRESS_BYTES: int = int(
    os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES))
)
STREAM_CHUNK_BYTES: int = int(
    os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES))
)
HEADER_TIMEOUT_SECONDS: float = float(
    os.getenv("HEADER_TIMEOUT_SECONDS", str(DEFAULT_HEADER_TIMEOUT_SECONDS))
)
TRANSPORT_READ_DEADLINE: float = float(
    os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_READ_DEADLINE_SECONDS))
)
ABSOLUTE_REQUEST_DEADLINE: float = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABS_DEADLINE_SECONDS))
)
MAX_CONCURRENCY: int = int(
    os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY))
)
SOCKET_BACKLOG: int = int(
    os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG))
)

_TUPLE_STRUCT = struct.Struct("<qqq")


class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing a strict header ingestion deadline."""

    def __init__(
        self,
        config: Config,
        server_state: ServerState,
        app_state: dict[str, Any],
        _loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        super().__init__(config, server_state, app_state, _loop=_loop)
        self._header_timeout_task: asyncio.TimerHandle | None = None

    def _arm_header_timeout(self) -> None:
        """Schedule a transport-level timeout if headers are not yet complete."""
        if (
            self._header_timeout_task is None
            and self.conn.their_state is h11.IDLE
        ):
            self._header_timeout_task = self.loop.call_later(
                HEADER_TIMEOUT_SECONDS,
                self._on_header_timeout,
            )

    def _cancel_header_timeout(self) -> None:
        """Cancel any pending header ingestion timeout."""
        if self._header_timeout_task is not None:
            self._header_timeout_task.cancel()
            self._header_timeout_task = None

    def _on_header_timeout(self) -> None:
        """Terminate connections whose HTTP headers do not arrive in time."""
        self._header_timeout_task = None
        if (
            self.transport is not None
            and not self.transport.is_closing()
            and self.conn.their_state is h11.IDLE
        ):
            logger.warning(
                "Header ingestion deadline exceeded for client=%s",
                self.client,
            )
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except OSError as exc:
                logger.debug("Failed writing 408 response: %s", exc)
            finally:
                self.transport.close()

    def connection_made(  # type: ignore[override]
        self, transport: asyncio.Transport
    ) -> None:
        """Arm header timeout as soon as the TCP connection is accepted."""
        super().connection_made(transport)
        self._arm_header_timeout()

    def data_received(self, data: bytes) -> None:
        """Track header completion and cancel the header timer once parsed."""
        if (
            self.conn.their_state is h11.IDLE
            and self._header_timeout_task is None
        ):
            self._arm_header_timeout()
        super().data_received(data)
        if self.conn.their_state is not h11.IDLE:
            self._cancel_header_timeout()

    def connection_lost(self, exc: Exception | None) -> None:
        """Ensure header timer cleanup on disconnect."""
        try:
            self._cancel_header_timeout()
        finally:
            super().connection_lost(exc)


def open_db_connection(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection configured for concurrent WAL access."""
    conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={DEFAULT_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(db_path: str) -> None:
    """Initialize schema and seed baseline accounts only if table is empty."""
    conn = open_db_connection(db_path)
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
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()
            count = int(row[0]) if row is not None else 0
            if count == 0:
                conn.executemany(
                    "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?)",
                    [(1, 1000), (2, 1000), (3, 1000)],
                )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _is_strict_int(value: Any) -> bool:
    """Return True if value is an int and not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


def _safe_rollback(conn: sqlite3.Connection) -> None:
    """Attempt to roll back an active SQLite transaction."""
    if conn.in_transaction:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error as exc:
            logger.debug("Rollback skipped or failed: %s", exc)


def _fetch_accounts_sync(db_path: str) -> list[dict[str, int]]:
    """Fetch all accounts ordered by id."""
    conn = open_db_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC"
        ).fetchall()
        return [{"id": int(row[0]), "balance": int(row[1])} for row in rows]
    finally:
        conn.close()


def _execute_transfer_sync(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    """Execute an atomic transfer with optional idempotency deduplication."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        if idempotency_key is not None:
            existing = conn.execute(
                "SELECT status_code, response_body "
                "FROM idempotency_keys WHERE key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                _safe_rollback(conn)
                return int(existing[0]), str(existing[1])

        from_row = conn.execute(
            "SELECT 1 FROM accounts WHERE id = ?",
            (from_id,),
        ).fetchone()
        if from_row is None:
            _safe_rollback(conn)
            return 404, json.dumps({"error": "Source account not found"})

        to_row = conn.execute(
            "SELECT 1 FROM accounts WHERE id = ?",
            (to_id,),
        ).fetchone()
        if to_row is None:
            _safe_rollback(conn)
            return 404, json.dumps({"error": "Destination account not found"})

        debit_cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? "
            "WHERE id = ? AND balance >= ?",
            (amount, from_id, amount),
        )
        if debit_cur.rowcount != 1:
            _safe_rollback(conn)
            return 409, json.dumps({"error": "Insufficient funds"})

        conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?",
            (amount, to_id),
        )

        body = json.dumps(
            {
                "status": "ok",
                "from_id": from_id,
                "to_id": to_id,
                "amount": amount,
            }
        )
        if idempotency_key is not None:
            conn.execute(
                "INSERT INTO idempotency_keys "
                "(key, status_code, response_body, created_at) "
                "VALUES (?, ?, ?, ?)",
                (idempotency_key, 200, body, time.time()),
            )
        conn.execute("COMMIT")
        return 200, body
    except sqlite3.OperationalError as exc:
        _safe_rollback(conn)
        logger.warning("SQLite contention during transfer: %s", exc)
        return 503, json.dumps({"error": "Database temporarily busy"})
    finally:
        conn.close()


def _parse_csv_line(
    raw_line: bytes, is_first_line: bool
) -> tuple[bool, tuple[int, int, int] | None, str | None]:
    """Parse a single CSV line into (skip, transfer_tuple, error_message)."""
    stripped = raw_line.strip()
    if not stripped:
        return True, None, None

    try:
        text = stripped.decode("utf-8")
    except UnicodeDecodeError:
        return False, None, "Invalid UTF-8 in CSV payload"

    if is_first_line and text.replace(" ", "").lower() == "from_id,to_id,amount":
        return True, None, None

    parts = text.split(",")
    if len(parts) != 3:
        return False, None, "Malformed CSV row: expected 3 columns"

    try:
        from_id = int(parts[0].strip())
        to_id = int(parts[1].strip())
        amount = int(parts[2].strip())
    except ValueError:
        return False, None, "Malformed CSV row: non-integer field"

    if amount <= 0 or from_id == to_id:
        return False, None, "Invalid transfer parameters in CSV row"

    return False, (from_id, to_id, amount), None


def _apply_import_file_sync(
    db_path: str, spool_file: Any
) -> tuple[int, str]:
    """Replay spooled transfers inside one atomic SQLite transaction."""
    spool_file.seek(0)
    conn = open_db_connection(db_path)
    imported_count = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        while True:
            packed = spool_file.read(_TUPLE_STRUCT.size)
            if not packed:
                break
            from_id, to_id, amount = _TUPLE_STRUCT.unpack(packed)

            from_row = conn.execute(
                "SELECT 1 FROM accounts WHERE id = ?",
                (from_id,),
            ).fetchone()
            if from_row is None:
                _safe_rollback(conn)
                return 404, json.dumps({"error": "Source account not found"})

            to_row = conn.execute(
                "SELECT 1 FROM accounts WHERE id = ?",
                (to_id,),
            ).fetchone()
            if to_row is None:
                _safe_rollback(conn)
                return 404, json.dumps(
                    {"error": "Destination account not found"}
                )

            debit_cur = conn.execute(
                "UPDATE accounts SET balance = balance - ? "
                "WHERE id = ? AND balance >= ?",
                (amount, from_id, amount),
            )
            if debit_cur.rowcount != 1:
                _safe_rollback(conn)
                return 409, json.dumps({"error": "Insufficient funds"})

            conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE id = ?",
                (amount, to_id),
            )
            imported_count += 1

        conn.execute("COMMIT")
        return 200, json.dumps({"status": "ok", "imported": imported_count})
    except sqlite3.OperationalError as exc:
        _safe_rollback(conn)
        logger.warning("SQLite contention during import: %s", exc)
        return 503, json.dumps({"error": "Database temporarily busy"})
    finally:
        conn.close()


async def _read_bounded_json_body(
    request: Request, max_bytes: int
) -> tuple[bytes | None, Response | None]:
    """Read a bounded request body with read and absolute deadlines."""
    content_length_raw = request.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw)
        except ValueError:
            return None, JSONResponse(
                {"error": "Invalid Content-Length"}, status_code=400
            )
        if declared_length < 0:
            return None, JSONResponse(
                {"error": "Invalid Content-Length"}, status_code=400
            )
        if declared_length > max_bytes:
            return None, JSONResponse(
                {"error": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )

    buf = bytearray()
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return None, JSONResponse(
                {"error": "Request Timeout"},
                status_code=408,
                headers={"Connection": "close"},
            )
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(
                stream_iter.__anext__(), timeout=timeout
            )
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError:
            return None, JSONResponse(
                {"error": "Request Timeout"},
                status_code=408,
                headers={"Connection": "close"},
            )
        except (ClientDisconnect, OSError):
            return None, JSONResponse(
                {"error": "Client disconnected"},
                status_code=400,
                headers={"Connection": "close"},
            )

        if len(buf) + len(chunk) > max_bytes:
            await _drain_stream_briefly(stream_iter)
            return None, JSONResponse(
                {"error": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )
        buf.extend(chunk)

    return bytes(buf), None


async def _drain_stream_briefly(stream_iter: AsyncIterator[bytes]) -> None:
    """Drain remaining stream chunks in constant memory up to a short cap."""
    drain_deadline = time.monotonic() + DEFAULT_DRAIN_DEADLINE_SECONDS
    while True:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
        except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect, OSError):
            break


async def get_accounts(request: Request) -> Response:
    """Handle GET /accounts."""
    db_path: str = request.app.state.db_path
    try:
        accounts = await asyncio.to_thread(_fetch_accounts_sync, db_path)
    except sqlite3.OperationalError as exc:
        logger.warning("SQLite busy on GET /accounts: %s", exc)
        return JSONResponse(
            {"error": "Database temporarily busy"}, status_code=503
        )
    return JSONResponse(accounts, status_code=200)


async def post_transfer(request: Request) -> Response:
    """Handle POST /transfer with atomic debit/credit and idempotency."""
    raw_body, err_response = await _read_bounded_json_body(
        request, DEFAULT_MAX_TRANSFER_BYTES
    )
    if err_response is not None:
        return err_response
    assert raw_body is not None

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"error": "JSON object expected"}, status_code=400)

    from_id = payload.get("from_id")
    to_id = payload.get("to_id")
    amount = payload.get("amount")

    if (
        not _is_strict_int(from_id)
        or not _is_strict_int(to_id)
        or not _is_strict_int(amount)
    ):
        return JSONResponse(
            {"error": "from_id, to_id, and amount must be integers"},
            status_code=400,
        )

    if amount <= 0 or from_id == to_id:
        return JSONResponse(
            {"error": "amount must be > 0 and from_id != to_id"},
            status_code=400,
        )

    idempotency_key = request.headers.get("idempotency-key")
    db_path: str = request.app.state.db_path

    status_code, body = await asyncio.to_thread(
        _execute_transfer_sync,
        db_path,
        from_id,
        to_id,
        amount,
        idempotency_key,
    )
    return Response(
        content=body, status_code=status_code, media_type="application/json"
    )


async def post_import(request: Request) -> Response:
    """Handle POST /import with incremental bounded streaming and rollback."""
    content_length_raw = request.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared_length = int(content_length_raw)
        except ValueError:
            return JSONResponse(
                {"error": "Invalid Content-Length"}, status_code=400
            )
        if declared_length < 0:
            return JSONResponse(
                {"error": "Invalid Content-Length"}, status_code=400
            )
        if declared_length > MAX_INGRESS_BYTES:
            return JSONResponse(
                {"error": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )

    db_path: str = request.app.state.db_path
    total_bytes = 0
    line_buffer = bytearray()
    seen_first_non_empty = False
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream()

    with tempfile.TemporaryFile(mode="w+b") as spool_file:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )
            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                chunk = await asyncio.wait_for(
                    stream_iter.__anext__(), timeout=timeout
                )
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )
            except (ClientDisconnect, OSError):
                return JSONResponse(
                    {"error": "Client disconnected"},
                    status_code=400,
                    headers={"Connection": "close"},
                )

            total_bytes += len(chunk)
            if total_bytes > MAX_INGRESS_BYTES:
                await _drain_stream_briefly(stream_iter)
                return JSONResponse(
                    {"error": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )

            offset = 0
            chunk_len = len(chunk)
            while offset < chunk_len:
                nl_idx = chunk.find(b"\n", offset)
                if nl_idx == -1:
                    tail = chunk[offset:]
                    if len(line_buffer) + len(tail) > DEFAULT_MAX_LINE_BYTES:
                        return JSONResponse(
                            {"error": "CSV line exceeds maximum length"},
                            status_code=400,
                        )
                    line_buffer.extend(tail)
                    break

                segment = chunk[offset:nl_idx]
                if len(line_buffer) + len(segment) > DEFAULT_MAX_LINE_BYTES:
                    return JSONResponse(
                        {"error": "CSV line exceeds maximum length"},
                        status_code=400,
                    )
                line_buffer.extend(segment)
                raw_line = bytes(line_buffer)
                line_buffer.clear()

                skip, parsed, parse_err = _parse_csv_line(
                    raw_line, not seen_first_non_empty
                )
                if parse_err is not None:
                    return JSONResponse({"error": parse_err}, status_code=400)
                if not skip and parsed is not None:
                    seen_first_non_empty = True
                    spool_file.write(_TUPLE_STRUCT.pack(*parsed))
                elif raw_line.strip():
                    seen_first_non_empty = True

                offset = nl_idx + 1

        if line_buffer:
            skip, parsed, parse_err = _parse_csv_line(
                bytes(line_buffer), not seen_first_non_empty
            )
            if parse_err is not None:
                return JSONResponse({"error": parse_err}, status_code=400)
            if not skip and parsed is not None:
                spool_file.write(_TUPLE_STRUCT.pack(*parsed))

        status_code, body = await asyncio.to_thread(
            _apply_import_file_sync, db_path, spool_file
        )
        return Response(
            content=body, status_code=status_code, media_type="application/json"
        )


def create_app(db_path: str) -> Starlette:
    """Construct the Starlette ASGI application."""

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        init_db(db_path)
        app.state.db_path = db_path
        logger.info("Initialized SQLite ledger at %s", db_path)
        yield

    routes = [
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
    app = Starlette(routes=routes, lifespan=lifespan)
    app.state.db_path = db_path
    return app


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for port and SQLite database path."""
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer ASGI Service"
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
        help="Path to the SQLite database file (default: wallet.db)",
    )
    return parser.parse_args()


def main() -> None:
    """Configure logging, initialize database, and start Uvicorn server."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    args = parse_args()
    init_db(args.db)
    app = create_app(args.db)

    config = Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        limit_concurrency=MAX_CONCURRENCY,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=4,
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
