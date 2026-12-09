"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import uvicorn
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

logger = logging.getLogger("transfer_service")

DEFAULT_MAX_INGRESS_BYTES = 2 * 1024 * 1024  # 2,097,152 bytes (2 MiB)
DEFAULT_MAX_TRANSFER_BYTES = 65_536
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_MAX_LINE_BYTES = 4_096
DEFAULT_MAX_CONCURRENCY = 128
DEFAULT_SOCKET_BACKLOG = 2_048
DEFAULT_HEADER_DEADLINE = 3.5
DEFAULT_READ_DEADLINE = 3.5
DEFAULT_ABS_DEADLINE = 15.0
DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 10_000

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
MAX_CONCURRENCY: int = int(
    os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY))
)
SOCKET_BACKLOG: int = int(
    os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG))
)
HEADER_INGESTION_DEADLINE: float = float(
    os.getenv("HEADER_INGESTION_DEADLINE", str(DEFAULT_HEADER_DEADLINE))
)
TRANSPORT_READ_DEADLINE: float = float(
    os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_READ_DEADLINE))
)
ABSOLUTE_REQUEST_DEADLINE: float = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABS_DEADLINE))
)
SQLITE_BUSY_TIMEOUT_MS: int = int(
    os.getenv("SQLITE_BUSY_TIMEOUT_MS", str(DEFAULT_SQLITE_BUSY_TIMEOUT_MS))
)


class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing a strict header ingestion deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None

    def _start_header_timer(self) -> None:
        """Schedule the header ingestion deadline timer if not already active."""
        if self._header_timer is None:
            self._header_timer = self.loop.call_later(
                HEADER_INGESTION_DEADLINE,
                self._on_header_timeout,
            )

    def _cancel_header_timer(self) -> None:
        """Cancel any active header ingestion deadline timer."""
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        """Terminate connections whose HTTP headers do not arrive within deadline."""
        self._header_timer = None
        if self.cycle is None and not self.transport.is_closing():
            logger.warning(
                "Header ingestion deadline exceeded",
                extra={"client": self.client},
            )
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except OSError:
                pass
            finally:
                self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        """Start the header ingestion timer as soon as a TCP connection opens."""
        super().connection_made(transport)
        self._start_header_timer()

    def data_received(self, data: bytes) -> None:
        """Feed incoming bytes and cancel the header timer once headers parse."""
        if self.cycle is None:
            self._start_header_timer()
        super().data_received(data)
        if self.cycle is not None:
            self._cancel_header_timer()

    def on_response_complete(self) -> None:
        """Reset header timer state when a keep-alive cycle completes."""
        self._cancel_header_timer()
        super().on_response_complete()

    def connection_lost(self, exc: Exception | None) -> None:
        """Ensure header timer is cancelled on disconnect."""
        try:
            self._cancel_header_timer()
        finally:
            super().connection_lost(exc)


def configure_logging() -> None:
    """Configure structured logging for the service."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def open_db_connection(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection configured for concurrent WAL access."""
    conn = sqlite3.connect(
        db_path,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_database(db_path: str) -> None:
    """Initialize schema and seed baseline accounts only if table is empty."""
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
        row = conn.execute("SELECT COUNT(*) FROM accounts;").fetchone()
        if row is not None and int(row[0]) == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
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


def _is_strict_int(value: Any) -> bool:
    """Return True if value is an int and not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


def _is_sqlite_contention(exc: sqlite3.OperationalError) -> bool:
    """Return True if a SQLite OperationalError indicates lock contention."""
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _execute_single_transfer(
    conn: sqlite3.Connection,
    from_id: int,
    to_id: int,
    amount: int,
) -> tuple[int, str]:
    """Execute one debit/credit pair inside an active transaction.

    Returns (status_code, error_detail). status_code == 200 on success.
    """
    from_row = conn.execute(
        "SELECT 1 FROM accounts WHERE id = ?;", (from_id,)
    ).fetchone()
    if from_row is None:
        return 404, f"Source account {from_id} not found"

    to_row = conn.execute(
        "SELECT 1 FROM accounts WHERE id = ?;", (to_id,)
    ).fetchone()
    if to_row is None:
        return 404, f"Destination account {to_id} not found"

    debit_cur = conn.execute(
        "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
        (amount, from_id, amount),
    )
    if debit_cur.rowcount != 1:
        return 409, f"Insufficient funds in account {from_id}"

    credit_cur = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
        (amount, to_id),
    )
    if credit_cur.rowcount != 1:
        return 404, f"Destination account {to_id} not found"

    return 200, ""


def list_accounts_sync(db_path: str) -> list[dict[str, int]]:
    """Fetch all accounts ordered by id."""
    conn = open_db_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": int(row[0]), "balance": int(row[1])} for row in rows]
    finally:
        conn.close()


def transfer_sync(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, dict[str, Any]]:
    """Atomically execute a transfer with optional Idempotency-Key deduplication."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")

        if idempotency_key:
            existing = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT;")
                return int(existing[0]), json.loads(str(existing[1]))

        status_code, detail = _execute_single_transfer(conn, from_id, to_id, amount)
        if status_code != 200:
            conn.execute("ROLLBACK;")
            return status_code, {"error": detail}

        payload: dict[str, Any] = {
            "status": "ok",
            "from_id": from_id,
            "to_id": to_id,
            "amount": amount,
        }
        if idempotency_key:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, status_code, response_body, created_at)
                VALUES (?, ?, ?, ?);
                """,
                (idempotency_key, 200, json.dumps(payload), time.time()),
            )

        conn.execute("COMMIT;")
        return 200, payload
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        if _is_sqlite_contention(exc):
            logger.warning("Database contention during transfer: %s", exc)
            return 503, {"error": "Database busy, please retry"}
        logger.exception("SQLite operational error during transfer")
        return 503, {"error": "Database unavailable"}
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


async def read_bounded_body(
    request: Request,
    max_bytes: int,
) -> tuple[bytes | None, Response | None]:
    """Read a request body with upfront Content-Length check, streaming cap, and deadlines."""
    raw_len = request.headers.get("content-length")
    if raw_len is not None:
        try:
            declared_len = int(raw_len)
        except ValueError:
            return None, JSONResponse(
                {"error": "Invalid Content-Length header"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len < 0:
            return None, JSONResponse(
                {"error": "Negative Content-Length header"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len > max_bytes:
            return None, Response(
                content=b"Payload Too Large",
                status_code=413,
                headers={"Connection": "close"},
            )

    buf = bytearray()
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter: AsyncIterator[bytes] = request.stream()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return None, Response(
                content=b"Request Timeout",
                status_code=408,
                headers={"Connection": "close"},
            )
        read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(anext(stream_iter), timeout=read_timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError:
            return None, Response(
                content=b"Request Timeout",
                status_code=408,
                headers={"Connection": "close"},
            )
        except ClientDisconnect:
            return None, Response(
                content=b"Client Disconnected",
                status_code=400,
                headers={"Connection": "close"},
            )

        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            return None, Response(
                content=b"Payload Too Large",
                status_code=413,
                headers={"Connection": "close"},
            )
        buf.extend(chunk)

    return bytes(buf), None


def _parse_csv_line(raw_line: str) -> tuple[int, int, int]:
    """Parse and validate a single `from_id,to_id,amount` CSV line."""
    parts = [part.strip() for part in raw_line.split(",")]
    if len(parts) != 3:
        raise ValueError("Expected 3 comma-separated fields")
    from_id = int(parts[0])
    to_id = int(parts[1])
    amount = int(parts[2])
    if amount <= 0 or from_id == to_id:
        raise ValueError("Invalid transfer parameters")
    return from_id, to_id, amount


def _apply_csv_lines_sync(
    conn: sqlite3.Connection,
    lines: list[str],
    state: dict[str, int],
) -> tuple[int, str]:
    """Validate and apply a batch of CSV lines inside an open SQLite transaction."""
    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped:
            continue
        state["line_index"] += 1
        if (
            state["line_index"] == 1
            and stripped.lower().replace(" ", "") == "from_id,to_id,amount"
        ):
            continue
        try:
            from_id, to_id, amount = _parse_csv_line(stripped)
        except ValueError as exc:
            return 400, f"Invalid CSV line {state['line_index']}: {exc}"

        status_code, detail = _execute_single_transfer(conn, from_id, to_id, amount)
        if status_code != 200:
            return status_code, detail
        state["applied"] += 1

    return 200, ""


def _begin_import_tx_sync(db_path: str) -> sqlite3.Connection:
    """Open a dedicated SQLite connection and begin an immediate transaction."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
    except Exception:
        conn.close()
        raise
    return conn


def _finish_import_tx_sync(conn: sqlite3.Connection, commit: bool) -> None:
    """Commit or rollback the import transaction and close the connection."""
    try:
        if commit:
            conn.execute("COMMIT;")
        else:
            conn.execute("ROLLBACK;")
    except sqlite3.Error:
        pass
    finally:
        conn.close()


async def handle_get_accounts(request: Request) -> Response:
    """Handle GET /accounts."""
    db_path: str = request.app.state.db_path
    try:
        accounts = await asyncio.to_thread(list_accounts_sync, db_path)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError as exc:
        if _is_sqlite_contention(exc):
            return JSONResponse(
                {"error": "Database busy"},
                status_code=503,
            )
        logger.exception("Failed to list accounts")
        return JSONResponse({"error": "Database unavailable"}, status_code=503)


async def handle_post_transfer(request: Request) -> Response:
    """Handle POST /transfer with atomic debit/credit and idempotency."""
    body, err_resp = await read_bounded_body(request, MAX_TRANSFER_BYTES)
    if err_resp is not None:
        return err_resp
    assert body is not None

    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"error": "JSON object required"}, status_code=400)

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
    status_code, resp_body = await asyncio.to_thread(
        transfer_sync,
        db_path,
        from_id,
        to_id,
        amount,
        idempotency_key,
    )
    return JSONResponse(resp_body, status_code=status_code)


async def handle_post_import(request: Request) -> Response:
    """Handle POST /import with incremental bounded streaming and full rollback."""
    raw_len = request.headers.get("content-length")
    if raw_len is not None:
        try:
            declared_len = int(raw_len)
        except ValueError:
            return JSONResponse(
                {"error": "Invalid Content-Length header"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len < 0:
            return JSONResponse(
                {"error": "Negative Content-Length header"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len > MAX_INGRESS_BYTES:
            return Response(
                content=b"Payload Too Large",
                status_code=413,
                headers={"Connection": "close"},
            )

    db_path: str = request.app.state.db_path
    try:
        conn = await asyncio.to_thread(_begin_import_tx_sync, db_path)
    except sqlite3.OperationalError as exc:
        if _is_sqlite_contention(exc):
            return JSONResponse(
                {"error": "Database busy"},
                status_code=503,
                headers={"Connection": "close"},
            )
        return JSONResponse(
            {"error": "Database unavailable"},
            status_code=503,
            headers={"Connection": "close"},
        )

    committed = False
    bytes_read = 0
    line_buf = bytearray()
    tx_state: dict[str, int] = {"line_index": 0, "applied": 0}
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter: AsyncIterator[bytes] = request.stream()

    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return Response(
                    content=b"Request Timeout",
                    status_code=408,
                    headers={"Connection": "close"},
                )

            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                chunk = await asyncio.wait_for(
                    anext(stream_iter), timeout=read_timeout
                )
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return Response(
                    content=b"Request Timeout",
                    status_code=408,
                    headers={"Connection": "close"},
                )
            except ClientDisconnect:
                logger.warning("Client disconnected during /import; rolling back")
                return Response(
                    content=b"Client Disconnected",
                    status_code=400,
                    headers={"Connection": "close"},
                )

            if not chunk:
                continue

            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                return Response(
                    content=b"Payload Too Large",
                    status_code=413,
                    headers={"Connection": "close"},
                )

            line_buf.extend(chunk)
            if b"\n" not in line_buf and len(line_buf) > MAX_LINE_BYTES:
                return JSONResponse(
                    {"error": "CSV line exceeds maximum length"},
                    status_code=400,
                    headers={"Connection": "close"},
                )

            parts = line_buf.split(b"\n")
            line_buf = bytearray(parts.pop())
            if len(line_buf) > MAX_LINE_BYTES:
                return JSONResponse(
                    {"error": "CSV line exceeds maximum length"},
                    status_code=400,
                    headers={"Connection": "close"},
                )

            if parts:
                try:
                    decoded_lines = [p.decode("utf-8") for p in parts]
                except UnicodeDecodeError:
                    return JSONResponse(
                        {"error": "Invalid UTF-8 in CSV payload"},
                        status_code=400,
                        headers={"Connection": "close"},
                    )

                status_code, detail = await asyncio.to_thread(
                    _apply_csv_lines_sync, conn, decoded_lines, tx_state
                )
                if status_code != 200:
                    return JSONResponse(
                        {"error": detail},
                        status_code=status_code,
                        headers={"Connection": "close"},
                    )

        if line_buf:
            try:
                final_line = line_buf.decode("utf-8")
            except UnicodeDecodeError:
                return JSONResponse(
                    {"error": "Invalid UTF-8 in CSV payload"},
                    status_code=400,
                    headers={"Connection": "close"},
                )
            status_code, detail = await asyncio.to_thread(
                _apply_csv_lines_sync, conn, [final_line], tx_state
            )
            if status_code != 200:
                return JSONResponse(
                    {"error": detail},
                    status_code=status_code,
                    headers={"Connection": "close"},
                )

        await asyncio.to_thread(_finish_import_tx_sync, conn, True)
        committed = True
        return JSONResponse(
            {"status": "ok", "imported": tx_state["applied"]},
            status_code=200,
        )
    except sqlite3.OperationalError as exc:
        if _is_sqlite_contention(exc):
            return JSONResponse(
                {"error": "Database busy"},
                status_code=503,
                headers={"Connection": "close"},
            )
        logger.exception("SQLite operational error during /import")
        return JSONResponse(
            {"error": "Database unavailable"},
            status_code=503,
            headers={"Connection": "close"},
        )
    finally:
        if not committed:
            await asyncio.to_thread(_finish_import_tx_sync, conn, False)


def create_app(db_path: str) -> Starlette:
    """Create and configure the Starlette ASGI application."""

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        init_database(db_path)
        app.state.db_path = db_path
        logger.info("Initialized ledger service with db=%s", db_path)
        yield

    routes = [
        Route("/accounts", handle_get_accounts, methods=["GET"]),
        Route("/transfer", handle_post_transfer, methods=["POST"]),
        Route("/import", handle_post_import, methods=["POST"]),
    ]
    app = Starlette(routes=routes, lifespan=lifespan)
    app.state.db_path = db_path
    return app


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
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
        help="Filesystem path to SQLite database file (default: wallet.db)",
    )
    return parser.parse_args()


def main() -> None:
    """Run the ASGI service via Uvicorn."""
    configure_logging()
    args = parse_args()
    app = create_app(args.db)
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        limit_concurrency=MAX_CONCURRENCY,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=3,
        log_level="warning",
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
