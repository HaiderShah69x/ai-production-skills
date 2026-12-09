"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sqlite3
import time
from typing import Any

import h11
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse
from starlette.routing import Route
import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

# Resource & robustness limits (parameterized from environment with contract defaults)
DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536    # 64 KiB
DEFAULT_MAX_TRANSFER_BYTES = 65_536    # 64 KiB
DEFAULT_MAX_LINE_BYTES = 4_096
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_SOCKET_BACKLOG = 128
DEFAULT_HEADER_DEADLINE = 3.5          # Strictly <= 4.0s contract limit
DEFAULT_TRANSPORT_READ_DEADLINE = 2.0
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 10.0
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", str(DEFAULT_MAX_INGRESS_BYTES)))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", str(DEFAULT_STREAM_CHUNK_BYTES)))
MAX_TRANSFER_BYTES = int(os.getenv("MAX_TRANSFER_BYTES", str(DEFAULT_MAX_TRANSFER_BYTES)))
MAX_LINE_BYTES = int(os.getenv("MAX_LINE_BYTES", str(DEFAULT_MAX_LINE_BYTES)))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY)))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", str(DEFAULT_SOCKET_BACKLOG)))
HEADER_DEADLINE = min(4.0, float(os.getenv("HEADER_DEADLINE", str(DEFAULT_HEADER_DEADLINE))))
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", str(DEFAULT_TRANSPORT_READ_DEADLINE))
)
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", str(DEFAULT_ABSOLUTE_REQUEST_DEADLINE))
)
BUSY_TIMEOUT_MS = int(os.getenv("BUSY_TIMEOUT_MS", str(DEFAULT_BUSY_TIMEOUT_MS)))

DB_PATH = "wallet.db"


class RequestTimeoutError(Exception):
    """Raised when a transport read or absolute request deadline expires."""


class PayloadTooLargeError(Exception):
    """Raised when an incoming payload exceeds configured byte limits."""


class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing a strict monotonic header ingestion deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_abs_handle: asyncio.TimerHandle | None = None
        self._header_idle_handle: asyncio.TimerHandle | None = None

    def _arm_header_timers(self) -> None:
        self._cancel_header_timers()
        self._header_abs_handle = self.loop.call_later(
            HEADER_DEADLINE, self._on_header_timeout
        )
        idle_limit = min(TRANSPORT_READ_DEADLINE, HEADER_DEADLINE)
        self._header_idle_handle = self.loop.call_later(
            idle_limit, self._on_header_timeout
        )

    def _reset_header_idle_timer(self) -> None:
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
            self._header_idle_handle = None
        idle_limit = min(TRANSPORT_READ_DEADLINE, HEADER_DEADLINE)
        self._header_idle_handle = self.loop.call_later(
            idle_limit, self._on_header_timeout
        )

    def _cancel_header_timers(self) -> None:
        if self._header_abs_handle is not None:
            self._header_abs_handle.cancel()
            self._header_abs_handle = None
        if self._header_idle_handle is not None:
            self._header_idle_handle.cancel()
            self._header_idle_handle = None

    def _on_header_timeout(self) -> None:
        self._cancel_header_timers()
        if self.cycle is not None or self.transport.is_closing():
            return
        try:
            body = b"Request Timeout"
            resp = (
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Content-Type: text/plain\r\n"
                b"Content-Length: 15\r\n"
                b"Connection: close\r\n\r\n" + body
            )
            self.transport.write(resp)
        except (OSError, RuntimeError):
            pass
        finally:
            try:
                self.transport.close()
            except (OSError, RuntimeError):
                pass

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        super().connection_made(transport)
        self._arm_header_timers()

    def data_received(self, data: bytes) -> None:
        if self.cycle is None and self._header_abs_handle is None:
            self._arm_header_timers()
        super().data_received(data)
        if self.cycle is not None or self.conn.their_state is not h11.IDLE:
            self._cancel_header_timers()
        elif self._header_abs_handle is not None:
            self._reset_header_idle_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._cancel_header_timers()
        finally:
            super().connection_lost(exc)


def open_db_connection(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection configured for concurrent multi-process WAL access."""
    conn = sqlite3.connect(
        db_path,
        timeout=BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS};")
    return conn


def init_db(db_path: str) -> None:
    """Initialize SQLite schema and WAL mode without overwriting pre-seeded rows."""
    conn = open_db_connection(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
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
                response_json TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        cur = conn.execute("SELECT COUNT(*) FROM accounts;")
        count = cur.fetchone()[0]
        if count == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
    finally:
        conn.close()


def _is_lock_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _execute_transfer_sync(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, dict[str, Any]]:
    """Execute an atomic transfer with optional idempotency in a single transaction."""
    max_attempts = 4
    for attempt in range(max_attempts):
        conn = open_db_connection(db_path)
        in_tx = False
        try:
            conn.execute("BEGIN IMMEDIATE;")
            in_tx = True

            if idempotency_key:
                row = conn.execute(
                    "SELECT status_code, response_json FROM idempotency_keys WHERE key = ?;",
                    (idempotency_key,),
                ).fetchone()
                if row is not None:
                    conn.execute("ROLLBACK;")
                    in_tx = False
                    return int(row[0]), json.loads(row[1])

            to_row = conn.execute(
                "SELECT id FROM accounts WHERE id = ?;", (to_id,)
            ).fetchone()
            if to_row is None:
                conn.execute("ROLLBACK;")
                in_tx = False
                return 404, {"error": f"Account {to_id} not found"}

            from_row = conn.execute(
                "SELECT id FROM accounts WHERE id = ?;", (from_id,)
            ).fetchone()
            if from_row is None:
                conn.execute("ROLLBACK;")
                in_tx = False
                return 404, {"error": f"Account {from_id} not found"}

            debit_cur = conn.execute(
                "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                (amount, from_id, amount),
            )
            if debit_cur.rowcount != 1:
                conn.execute("ROLLBACK;")
                in_tx = False
                return 409, {"error": "Insufficient funds"}

            credit_cur = conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                (amount, to_id),
            )
            if credit_cur.rowcount != 1:
                conn.execute("ROLLBACK;")
                in_tx = False
                return 404, {"error": f"Account {to_id} not found"}

            payload: dict[str, Any] = {
                "status": "ok",
                "from_id": from_id,
                "to_id": to_id,
                "amount": amount,
            }
            if idempotency_key:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, status_code, response_json, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (idempotency_key, 200, json.dumps(payload), time.time()),
                )

            conn.execute("COMMIT;")
            in_tx = False
            return 200, payload
        except sqlite3.OperationalError as exc:
            if in_tx:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
            if _is_lock_error(exc) and attempt < max_attempts - 1:
                time.sleep(0.01 * (attempt + 1) + random.uniform(0.0, 0.015))
                continue
            return 503, {"error": "Database temporarily busy"}
        finally:
            if in_tx:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
            conn.close()

    return 503, {"error": "Database temporarily busy"}


def _list_accounts_sync(db_path: str) -> list[dict[str, int]]:
    conn = open_db_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read request body with upfront Content-Length check, streaming cap, and deadlines."""
    cl_header = request.headers.get("content-length")
    if cl_header is not None:
        try:
            declared = int(cl_header)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if declared < 0:
            raise ValueError("Negative Content-Length header")
        if declared > max_bytes:
            raise PayloadTooLargeError()

    buf = bytearray()
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream().__aiter__()

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            raise RequestTimeoutError("Request body deadline exceeded")
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError as exc:
            raise RequestTimeoutError("Request body read timed out") from exc

        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream_briefly(stream_iter)
            raise PayloadTooLargeError()
        buf.extend(chunk)

    return bytes(buf)


async def _drain_stream_briefly(stream_iter: Any, drain_seconds: float = 0.2) -> None:
    """Discard in-flight stream chunks in constant memory up to a short drain deadline."""
    drain_deadline = time.monotonic() + drain_seconds
    while True:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
        except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect, OSError):
            break


def _parse_int_strict(val: Any) -> int | None:
    if isinstance(val, bool) or not isinstance(val, int):
        return None
    return val


async def get_accounts(request: Request) -> JSONResponse:
    try:
        accounts = await asyncio.to_thread(_list_accounts_sync, DB_PATH)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError:
        return JSONResponse({"error": "Database temporarily busy"}, status_code=503)


async def post_transfer(request: Request) -> JSONResponse:
    try:
        raw_body = await _read_bounded_body(request, MAX_TRANSFER_BYTES)
    except PayloadTooLargeError:
        return JSONResponse(
            {"error": "Payload Too Large"},
            status_code=413,
            headers={"Connection": "close"},
        )
    except RequestTimeoutError:
        return JSONResponse(
            {"error": "Request Timeout"},
            status_code=408,
            headers={"Connection": "close"},
        )
    except ClientDisconnect:
        return JSONResponse({"error": "Client disconnected"}, status_code=400)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)

    try:
        data = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

    if not isinstance(data, dict):
        return JSONResponse({"error": "JSON body must be an object"}, status_code=400)

    from_id = _parse_int_strict(data.get("from_id"))
    to_id = _parse_int_strict(data.get("to_id"))
    amount = _parse_int_strict(data.get("amount"))

    if from_id is None or to_id is None or amount is None:
        return JSONResponse(
            {"error": "from_id, to_id, and amount must be integers"}, status_code=400
        )
    if amount <= 0 or from_id == to_id:
        return JSONResponse(
            {"error": "Invalid transfer parameters"}, status_code=400
        )

    raw_idem = request.headers.get("idempotency-key")
    idempotency_key = raw_idem.strip() if raw_idem and raw_idem.strip() else None

    status_code, payload = await asyncio.to_thread(
        _execute_transfer_sync, DB_PATH, from_id, to_id, amount, idempotency_key
    )
    return JSONResponse(payload, status_code=status_code)


def _begin_import_tx_sync(db_path: str) -> sqlite3.Connection:
    max_attempts = 4
    for attempt in range(max_attempts):
        conn = open_db_connection(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            return conn
        except sqlite3.OperationalError as exc:
            conn.close()
            if _is_lock_error(exc) and attempt < max_attempts - 1:
                time.sleep(0.01 * (attempt + 1) + random.uniform(0.0, 0.015))
                continue
            raise
    raise sqlite3.OperationalError("database is locked")


def _apply_import_lines_sync(
    conn: sqlite3.Connection, lines: list[str], seen_non_empty: bool
) -> tuple[int, bool, tuple[int, str] | None]:
    """Parse and apply a batch of CSV lines inside the active SQLite transaction."""
    applied = 0
    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        if not seen_non_empty:
            seen_non_empty = True
            if line.lower().replace(" ", "") == "from_id,to_id,amount":
                continue

        parts = line.split(",")
        if len(parts) != 3:
            return applied, seen_non_empty, (400, f"Malformed CSV line: {line}")

        try:
            from_id = int(parts[0].strip())
            to_id = int(parts[1].strip())
            amount = int(parts[2].strip())
        except ValueError:
            return applied, seen_non_empty, (400, f"Non-integer CSV values: {line}")

        if amount <= 0 or from_id == to_id:
            return applied, seen_non_empty, (400, "Invalid transfer values in CSV")

        to_row = conn.execute(
            "SELECT id FROM accounts WHERE id = ?;", (to_id,)
        ).fetchone()
        if to_row is None:
            return applied, seen_non_empty, (404, f"Account {to_id} not found")

        from_row = conn.execute(
            "SELECT id FROM accounts WHERE id = ?;", (from_id,)
        ).fetchone()
        if from_row is None:
            return applied, seen_non_empty, (404, f"Account {from_id} not found")

        debit_cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if debit_cur.rowcount != 1:
            return applied, seen_non_empty, (409, "Insufficient funds")

        conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        applied += 1

    return applied, seen_non_empty, None


def _finalize_import_tx_sync(conn: sqlite3.Connection, commit: bool) -> None:
    try:
        conn.execute("COMMIT;" if commit else "ROLLBACK;")
    except sqlite3.Error:
        if commit:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise
    finally:
        conn.close()


async def post_import(request: Request) -> JSONResponse:
    cl_header = request.headers.get("content-length")
    if cl_header is not None:
        try:
            declared = int(cl_header)
        except ValueError:
            return JSONResponse({"error": "Invalid Content-Length"}, status_code=400)
        if declared < 0:
            return JSONResponse({"error": "Negative Content-Length"}, status_code=400)
        if declared > MAX_INGRESS_BYTES:
            return JSONResponse(
                {"error": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )

    try:
        conn = await asyncio.to_thread(_begin_import_tx_sync, DB_PATH)
    except sqlite3.OperationalError:
        return JSONResponse({"error": "Database temporarily busy"}, status_code=503)

    committed = False
    bytes_read = 0
    line_buf = bytearray()
    seen_non_empty = False
    total_applied = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream().__aiter__()

    try:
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
                chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=timeout)
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )

            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                await _drain_stream_briefly(stream_iter)
                return JSONResponse(
                    {"error": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )

            if not chunk:
                continue

            line_buf.extend(chunk)
            lines_to_process: list[str] = []
            while True:
                nl_idx = line_buf.find(b"\n")
                if nl_idx == -1:
                    if len(line_buf) > MAX_LINE_BYTES:
                        return JSONResponse(
                            {"error": "CSV line exceeds maximum length"},
                            status_code=400,
                        )
                    break
                raw_line = bytes(line_buf[:nl_idx])
                del line_buf[: nl_idx + 1]
                try:
                    lines_to_process.append(raw_line.decode("utf-8"))
                except UnicodeDecodeError:
                    return JSONResponse(
                        {"error": "Invalid UTF-8 in CSV payload"}, status_code=400
                    )

            if lines_to_process:
                applied, seen_non_empty, err = await asyncio.to_thread(
                    _apply_import_lines_sync, conn, lines_to_process, seen_non_empty
                )
                total_applied += applied
                if err is not None:
                    return JSONResponse({"error": err[1]}, status_code=err[0])

        # Process any trailing line without a final newline
        if line_buf:
            try:
                trailing_line = bytes(line_buf).decode("utf-8")
            except UnicodeDecodeError:
                return JSONResponse(
                    {"error": "Invalid UTF-8 in CSV payload"}, status_code=400
                )
            applied, seen_non_empty, err = await asyncio.to_thread(
                _apply_import_lines_sync, conn, [trailing_line], seen_non_empty
            )
            total_applied += applied
            if err is not None:
                return JSONResponse({"error": err[1]}, status_code=err[0])

        await asyncio.to_thread(_finalize_import_tx_sync, conn, True)
        committed = True
        return JSONResponse(
            {"status": "ok", "imported": total_applied}, status_code=200
        )
    except ClientDisconnect:
        return JSONResponse({"error": "Client disconnected"}, status_code=400)
    except sqlite3.OperationalError:
        return JSONResponse({"error": "Database temporarily busy"}, status_code=503)
    finally:
        if not committed:
            await asyncio.to_thread(_finalize_import_tx_sync, conn, False)


app = Starlette(
    routes=[
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer"
    )
    parser.add_argument("--port", type=int, default=8000, help="Port on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="SQLite DB path")
    return parser.parse_args()


def main() -> None:
    global DB_PATH
    args = parse_args()
    DB_PATH = args.db
    init_db(DB_PATH)

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,  # type: ignore[arg-type]
        backlog=SOCKET_BACKLOG,
        limit_concurrency=MAX_CONCURRENCY,
        timeout_keep_alive=2,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
