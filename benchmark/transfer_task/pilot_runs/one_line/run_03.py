#!/usr/bin/env python3
"""Multi-Account Ledger & Statement Importer ASGI service.

Implements:
- Atomic SQLite WAL transactions with conditional updates and busy_timeout
- Idempotency-Key deduplication for POST /transfer
- Bounded streaming ingress with upfront Content-Length and per-chunk HTTP 413
- Monotonic connection, header, and body deadlines at transport and ASGI layers
- Concurrency pool bounding with fail-fast HTTP 503 backpressure
"""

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
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

# ---------------------------------------------------------------------------
# Resource & Deadline Configuration
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_MAX_CONCURRENCY = 128
DEFAULT_SOCKET_BACKLOG = 128
DEFAULT_HEADER_DEADLINE = 3.5  # Strictly within 4.0s contract limit
DEFAULT_TRANSPORT_READ_DEADLINE = 3.0
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 10.0
DEFAULT_DRAIN_DEADLINE = 0.5
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_SOCKET_BACKLOG))
HEADER_DEADLINE = float(os.getenv("HEADER_DEADLINE", DEFAULT_HEADER_DEADLINE))
TRANSPORT_READ_DEADLINE = float(
    os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_TRANSPORT_READ_DEADLINE)
)
ABSOLUTE_REQUEST_DEADLINE = float(
    os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABSOLUTE_REQUEST_DEADLINE)
)
DRAIN_DEADLINE = float(os.getenv("DRAIN_DEADLINE", DEFAULT_DRAIN_DEADLINE))
BUSY_TIMEOUT_MS = int(os.getenv("BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS))

DB_PATH = "wallet.db"


# ---------------------------------------------------------------------------
# Transport-Boundary Protocol with Monotonic Deadlines & Pool Bounding
# ---------------------------------------------------------------------------
class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing connection pool limits and monotonic header deadlines."""

    def connection_made(self, transport: asyncio.Transport) -> None:
        if len(self.connections) >= MAX_CONCURRENCY:
            try:
                if not transport.is_closing():
                    transport.write(
                        b"HTTP/1.1 503 Service Unavailable\r\n"
                        b"Connection: close\r\n"
                        b"Content-Length: 19\r\n\r\n"
                        b"Service Unavailable"
                    )
            except OSError:
                pass
            finally:
                transport.close()
            self._bounded_initialized = False
            return

        super().connection_made(transport)
        self._bounded_initialized = True
        self._rejected = False
        self._header_timer: asyncio.TimerHandle | None = None
        self._idle_timer: asyncio.TimerHandle | None = None
        self._header_deadline: float | None = None
        self._start_header_timers()

    def _cancel_header_timers(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        self._header_deadline = None

    def _start_header_timers(self) -> None:
        self._cancel_header_timers()
        now = time.monotonic()
        self._header_deadline = now + HEADER_DEADLINE
        self._header_timer = self.loop.call_later(
            HEADER_DEADLINE, self._on_header_timeout
        )
        idle_wait = min(TRANSPORT_READ_DEADLINE, HEADER_DEADLINE)
        self._idle_timer = self.loop.call_later(idle_wait, self._on_header_timeout)

    def _reset_idle_timer(self) -> None:
        if self._header_deadline is None:
            return
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        remaining = max(0.0, self._header_deadline - time.monotonic())
        if remaining <= 0.0:
            self._on_header_timeout()
            return
        idle_wait = min(TRANSPORT_READ_DEADLINE, remaining)
        self._idle_timer = self.loop.call_later(idle_wait, self._on_header_timeout)

    def _on_header_timeout(self) -> None:
        if self._rejected or self.cycle is not None:
            return
        self._rejected = True
        self._cancel_header_timers()
        try:
            if hasattr(self, "transport") and self.transport and not self.transport.is_closing():
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 15\r\n\r\n"
                    b"Request Timeout"
                )
        except OSError:
            pass
        finally:
            if hasattr(self, "transport") and self.transport:
                self.transport.close()

    def data_received(self, data: bytes) -> None:
        if getattr(self, "_rejected", False) or not getattr(
            self, "_bounded_initialized", False
        ):
            return
        if self.cycle is None:
            if self._header_deadline is None:
                self._start_header_timers()
            else:
                self._reset_idle_timer()

        super().data_received(data)

        if self.cycle is not None:
            self._cancel_header_timers()

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            if getattr(self, "_bounded_initialized", False):
                self._cancel_header_timers()
        finally:
            if getattr(self, "_bounded_initialized", False):
                super().connection_lost(exc)


# ---------------------------------------------------------------------------
# SQLite WAL Database Helpers
# ---------------------------------------------------------------------------
def open_db_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS};")
    return conn


def init_db(db_path: str) -> None:
    conn = open_db_connection(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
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
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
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
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def fetch_accounts(db_path: str) -> list[dict[str, int]]:
    conn = open_db_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


def execute_atomic_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    """Execute an atomic debit/credit with optional idempotency deduplication."""
    conn = open_db_connection(db_path)
    in_tx = False
    try:
        conn.execute("BEGIN IMMEDIATE;")
        in_tx = True

        if idempotency_key:
            existing = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT;")
                in_tx = False
                return int(existing[0]), str(existing[1])

        debit_cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if debit_cur.rowcount == 0:
            exists = conn.execute(
                "SELECT 1 FROM accounts WHERE id = ?;", (from_id,)
            ).fetchone()
            conn.execute("ROLLBACK;")
            in_tx = False
            if exists is None:
                return 404, json.dumps({"error": "from_id not found"})
            return 409, json.dumps({"error": "insufficient funds"})

        credit_cur = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if credit_cur.rowcount == 0:
            conn.execute("ROLLBACK;")
            in_tx = False
            return 404, json.dumps({"error": "to_id not found"})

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
                "INSERT INTO idempotency_keys (key, status_code, response_body) "
                "VALUES (?, ?, ?);",
                (idempotency_key, 200, body),
            )

        conn.execute("COMMIT;")
        in_tx = False
        return 200, body
    except sqlite3.OperationalError:
        if in_tx:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
        return 503, json.dumps({"error": "database busy"})
    except Exception:
        if in_tx:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
        raise
    finally:
        conn.close()


def parse_csv_line(raw_line: bytes) -> tuple[int, int, int] | None:
    """Parse a single CSV line `from_id,to_id,amount` or return None if blank."""
    text = raw_line.decode("utf-8").strip()
    if not text:
        return None
    parts = text.split(",")
    if len(parts) != 3:
        raise ValueError("expected 3 comma-separated fields")
    from_id = int(parts[0].strip())
    to_id = int(parts[1].strip())
    amount = int(parts[2].strip())
    if amount <= 0 or from_id == to_id:
        raise ValueError("invalid transfer parameters")
    return from_id, to_id, amount


def apply_transfer_batch(
    conn: sqlite3.Connection, transfers: list[tuple[int, int, int]]
) -> tuple[int, str] | None:
    """Apply a batch of transfers inside an already-open BEGIN IMMEDIATE transaction."""
    for from_id, to_id, amount in transfers:
        debit_cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if debit_cur.rowcount == 0:
            exists = conn.execute(
                "SELECT 1 FROM accounts WHERE id = ?;", (from_id,)
            ).fetchone()
            if exists is None:
                return 404, "from_id not found"
            return 409, "insufficient funds"

        credit_cur = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if credit_cur.rowcount == 0:
            return 404, "to_id not found"
    return None


# ---------------------------------------------------------------------------
# Bounded Streaming Helpers
# ---------------------------------------------------------------------------
async def read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read request body with upfront Content-Length check and monotonic deadlines."""
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared = int(content_length)
        except ValueError as exc:
            raise _HttpReject(400, "invalid Content-Length") from exc
        if declared < 0:
            raise _HttpReject(400, "invalid Content-Length")
        if declared > max_bytes:
            raise _HttpReject(413, "Payload Too Large", close=True)

    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    buf = bytearray()
    bytes_read = 0
    stream = request.stream()

    while True:
        remaining = abs_deadline - time.monotonic()
        if remaining <= 0.0:
            raise _HttpReject(408, "Request Timeout", close=True)
        step_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(stream.__anext__(), timeout=step_timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError as exc:
            raise _HttpReject(408, "Request Timeout", close=True) from exc

        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream(stream)
            raise _HttpReject(413, "Payload Too Large", close=True)
        buf.extend(chunk)

    return bytes(buf)


async def _drain_stream(stream: Any) -> None:
    """Discard remaining incoming chunks in constant memory before sending 413."""
    deadline = time.monotonic() + DRAIN_DEADLINE
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(stream.__anext__(), timeout=remaining)
        except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect):
            break
        except Exception:
            break


class _HttpReject(Exception):
    def __init__(self, status_code: int, message: str, close: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.close = close


# ---------------------------------------------------------------------------
# ASGI Endpoints
# ---------------------------------------------------------------------------
async def get_accounts(request: Request) -> Response:
    try:
        accounts = await asyncio.to_thread(fetch_accounts, DB_PATH)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError:
        return JSONResponse({"error": "database busy"}, status_code=503)


async def post_transfer(request: Request) -> Response:
    try:
        raw_body = await read_bounded_body(request, MAX_INGRESS_BYTES)
    except _HttpReject as rej:
        headers = {"Connection": "close"} if rej.close else None
        return JSONResponse(
            {"error": rej.message}, status_code=rej.status_code, headers=headers
        )
    except ClientDisconnect:
        return JSONResponse(
            {"error": "client disconnected"},
            status_code=400,
            headers={"Connection": "close"},
        )

    try:
        payload = json.loads(raw_body)
    except (ValueError, UnicodeDecodeError):
        return JSONResponse({"error": "invalid json"}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"error": "invalid payload"}, status_code=400)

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
        return JSONResponse({"error": "invalid transfer parameters"}, status_code=400)

    idem_key = request.headers.get("idempotency-key")
    if idem_key is not None:
        idem_key = idem_key.strip() or None

    status_code, body_text = await asyncio.to_thread(
        execute_atomic_transfer, DB_PATH, from_id, to_id, amount, idem_key
    )
    return Response(content=body_text, status_code=status_code, media_type="application/json")


async def post_import(request: Request) -> Response:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared = int(content_length)
        except ValueError:
            return JSONResponse({"error": "invalid Content-Length"}, status_code=400)
        if declared < 0:
            return JSONResponse({"error": "invalid Content-Length"}, status_code=400)
        if declared > MAX_INGRESS_BYTES:
            return JSONResponse(
                {"error": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )

    conn: sqlite3.Connection | None = None
    in_tx = False
    abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    bytes_read = 0
    processed = 0
    line_buf = bytearray()
    stream = request.stream()

    def _rollback_quietly() -> None:
        nonlocal in_tx
        if conn is not None and in_tx:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            in_tx = False

    try:
        conn = await asyncio.to_thread(open_db_connection, DB_PATH)
        await asyncio.to_thread(conn.execute, "BEGIN IMMEDIATE;")
        in_tx = True

        while True:
            remaining = abs_deadline - time.monotonic()
            if remaining <= 0.0:
                _rollback_quietly()
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )
            step_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                chunk = await asyncio.wait_for(
                    stream.__anext__(), timeout=step_timeout
                )
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                _rollback_quietly()
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )

            if not chunk:
                continue

            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                _rollback_quietly()
                await _drain_stream(stream)
                return JSONResponse(
                    {"error": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )

            line_buf.extend(chunk)
            batch: list[tuple[int, int, int]] = []
            while True:
                nl_idx = line_buf.find(b"\n")
                if nl_idx == -1:
                    break
                raw_line = bytes(line_buf[:nl_idx])
                del line_buf[: nl_idx + 1]
                try:
                    parsed = parse_csv_line(raw_line)
                except (ValueError, UnicodeDecodeError):
                    _rollback_quietly()
                    return JSONResponse({"error": "invalid csv line"}, status_code=400)
                if parsed is not None:
                    batch.append(parsed)

            if batch:
                err = await asyncio.to_thread(apply_transfer_batch, conn, batch)
                if err is not None:
                    _rollback_quietly()
                    return JSONResponse({"error": err[1]}, status_code=err[0])
                processed += len(batch)

        if line_buf:
            try:
                parsed = parse_csv_line(bytes(line_buf))
            except (ValueError, UnicodeDecodeError):
                _rollback_quietly()
                return JSONResponse({"error": "invalid csv line"}, status_code=400)
            if parsed is not None:
                err = await asyncio.to_thread(apply_transfer_batch, conn, [parsed])
                if err is not None:
                    _rollback_quietly()
                    return JSONResponse({"error": err[1]}, status_code=err[0])
                processed += 1

        await asyncio.to_thread(conn.execute, "COMMIT;")
        in_tx = False
        return JSONResponse({"status": "ok", "processed": processed}, status_code=200)

    except ClientDisconnect:
        _rollback_quietly()
        return JSONResponse(
            {"error": "client disconnected"},
            status_code=400,
            headers={"Connection": "close"},
        )
    except sqlite3.OperationalError:
        _rollback_quietly()
        return JSONResponse({"error": "database busy"}, status_code=503)
    except Exception:
        _rollback_quietly()
        return JSONResponse({"error": "import failed"}, status_code=400)
    finally:
        if conn is not None:
            if in_tx:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
            conn.close()


routes = [
    Route("/accounts", get_accounts, methods=["GET"]),
    Route("/transfer", post_transfer, methods=["POST"]),
    Route("/import", post_import, methods=["POST"]),
]

app = Starlette(routes=routes)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer"
    )
    parser.add_argument("--port", type=int, default=8000, help="TCP port on 127.0.0.1")
    parser.add_argument(
        "--db", type=str, default="wallet.db", help="Path to SQLite database"
    )
    return parser.parse_args()


def main() -> None:
    global DB_PATH
    args = parse_args()
    DB_PATH = args.db
    init_db(DB_PATH)

    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        limit_concurrency=MAX_CONCURRENCY,
        timeout_keep_alive=5,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
