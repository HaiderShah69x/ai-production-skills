"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import struct
import tempfile
import threading
import time
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_MAX_CONCURRENCY = 64
DEFAULT_SOCKET_BACKLOG = 2048
DEFAULT_TRANSPORT_READ_DEADLINE = 2.0
DEFAULT_ABSOLUTE_REQUEST_DEADLINE = 10.0
DEFAULT_HEADER_READ_DEADLINE = 3.5
DEFAULT_DB_BUSY_TIMEOUT_MS = 5000
MAX_LINE_BYTES = 4096
DRAIN_DEADLINE_SECONDS = 0.25
CONCURRENCY_ACQUIRE_TIMEOUT = 0.1

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_SOCKET_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_TRANSPORT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABSOLUTE_REQUEST_DEADLINE))
HEADER_READ_DEADLINE = min(float(os.getenv("HEADER_READ_DEADLINE", DEFAULT_HEADER_READ_DEADLINE)), 4.0)
DB_BUSY_TIMEOUT_MS = int(os.getenv("DB_BUSY_TIMEOUT_MS", DEFAULT_DB_BUSY_TIMEOUT_MS))

TRANSFER_STRUCT = struct.Struct("<qqq")

_thread_local = threading.local()
_db_path_global = "wallet.db"
_concurrency_sem: asyncio.Semaphore | None = None


def _configure_connection(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={DB_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")


def _get_db_connection() -> sqlite3.Connection:
    conn: sqlite3.Connection | None = getattr(_thread_local, "conn", None)
    db_path: str | None = getattr(_thread_local, "db_path", None)
    if conn is None or db_path != _db_path_global:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        conn = sqlite3.connect(
            _db_path_global,
            timeout=DB_BUSY_TIMEOUT_MS / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        _configure_connection(conn)
        _thread_local.conn = conn
        _thread_local.db_path = _db_path_global
    return conn


def init_db(db_path: str) -> None:
    """Initialize SQLite schema and seed baseline accounts only if table is empty."""
    conn = sqlite3.connect(
        db_path,
        timeout=DB_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
    )
    try:
        _configure_connection(conn)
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
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


class BoundedH11Protocol(H11Protocol):
    """H11Protocol subclass enforcing monotonic header-ingestion deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None
        self._header_abs_deadline: float | None = None

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _schedule_header_timeout(self) -> None:
        self._cancel_header_timer()
        if self._header_abs_deadline is None:
            self._header_abs_deadline = time.monotonic() + HEADER_READ_DEADLINE
        remaining = max(0.0, self._header_abs_deadline - time.monotonic())
        if remaining <= 0.0:
            self._on_header_timeout()
            return
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        self._header_timer = self.loop.call_later(timeout, self._on_header_timeout)

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self.cycle is None and self.transport is not None and not self.transport.is_closing():
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except OSError:
                pass
            self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:
        super().connection_made(transport)
        self._header_abs_deadline = time.monotonic() + HEADER_READ_DEADLINE
        self._schedule_header_timeout()

    def data_received(self, data: bytes) -> None:
        was_waiting_headers = self.cycle is None
        if was_waiting_headers:
            if self._header_abs_deadline is None:
                self._header_abs_deadline = time.monotonic() + HEADER_READ_DEADLINE
            self._cancel_header_timer()
        super().data_received(data)
        if self.cycle is not None:
            self._cancel_header_timer()
            self._header_abs_deadline = None
        elif was_waiting_headers and self.transport is not None and not self.transport.is_closing():
            self._schedule_header_timeout()

    def on_response_complete(self) -> None:
        self._cancel_header_timer()
        self._header_abs_deadline = None
        super().on_response_complete()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timer()
        self._header_abs_deadline = None
        super().connection_lost(exc)


async def _acquire_slot() -> bool:
    assert _concurrency_sem is not None
    try:
        await asyncio.wait_for(_concurrency_sem.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
        return True
    except asyncio.TimeoutError:
        return False


def _db_list_accounts() -> list[dict[str, int]]:
    conn = _get_db_connection()
    rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id ASC;").fetchall()
    return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]


def _db_execute_transfer(
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    conn = _get_db_connection()
    in_tx = False
    try:
        conn.execute("BEGIN IMMEDIATE;")
        in_tx = True

        if idempotency_key:
            cached = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if cached is not None:
                conn.execute("COMMIT;")
                in_tx = False
                return int(cached[0]), str(cached[1])

        cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cur.rowcount == 0:
            src = conn.execute("SELECT balance FROM accounts WHERE id = ?;", (from_id,)).fetchone()
            conn.execute("ROLLBACK;")
            in_tx = False
            if src is None:
                return 404, json.dumps({"error": "source account not found"})
            return 409, json.dumps({"error": "insufficient funds"})

        cur = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if cur.rowcount == 0:
            conn.execute("ROLLBACK;")
            in_tx = False
            return 404, json.dumps({"error": "destination account not found"})

        body = json.dumps(
            {"status": "ok", "from_id": from_id, "to_id": to_id, "amount": amount}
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


def _db_execute_import(spool_file: tempfile.SpooledTemporaryFile[bytes], count: int) -> tuple[int, str]:
    conn = _get_db_connection()
    in_tx = False
    try:
        spool_file.seek(0)
        conn.execute("BEGIN IMMEDIATE;")
        in_tx = True

        while True:
            rec = spool_file.read(TRANSFER_STRUCT.size)
            if not rec:
                break
            from_id, to_id, amount = TRANSFER_STRUCT.unpack(rec)

            cur = conn.execute(
                "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                (amount, from_id, amount),
            )
            if cur.rowcount == 0:
                src = conn.execute("SELECT balance FROM accounts WHERE id = ?;", (from_id,)).fetchone()
                conn.execute("ROLLBACK;")
                in_tx = False
                if src is None:
                    return 404, json.dumps({"error": f"source account {from_id} not found"})
                return 409, json.dumps({"error": f"insufficient funds in account {from_id}"})

            cur = conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                (amount, to_id),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK;")
                in_tx = False
                return 404, json.dumps({"error": f"destination account {to_id} not found"})

        conn.execute("COMMIT;")
        in_tx = False
        return 200, json.dumps({"status": "ok", "imported": count})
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


def _parse_csv_line(raw_line: bytes, is_first_non_empty: bool) -> tuple[int, int, int] | None:
    text = raw_line.decode("utf-8", errors="strict").strip()
    if not text:
        return None
    if is_first_non_empty and text.lower().replace(" ", "") == "from_id,to_id,amount":
        return None
    parts = text.split(",")
    if len(parts) != 3:
        raise ValueError("expected 3 comma-separated fields")
    from_id = int(parts[0].strip())
    to_id = int(parts[1].strip())
    amount = int(parts[2].strip())
    if amount <= 0 or from_id == to_id:
        raise ValueError("invalid transfer values")
    return from_id, to_id, amount


async def _drain_stream(stream_iter: Any) -> None:
    drain_deadline = time.monotonic() + DRAIN_DEADLINE_SECONDS
    while True:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
        except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect, OSError):
            break


async def _read_bounded_body(request: Request, max_bytes: int) -> tuple[bytes | None, Response | None]:
    content_length_hdr = request.headers.get("content-length")
    if content_length_hdr is not None:
        try:
            declared_len = int(content_length_hdr)
        except ValueError:
            return None, JSONResponse({"error": "Invalid Content-Length"}, status_code=400, headers={"Connection": "close"})
        if declared_len < 0:
            return None, JSONResponse({"error": "Invalid Content-Length"}, status_code=400, headers={"Connection": "close"})
        if declared_len > max_bytes:
            return None, JSONResponse({"error": "Payload Too Large"}, status_code=413, headers={"Connection": "close"})

    buf = bytearray()
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream().__aiter__()

    while True:
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            return None, JSONResponse({"error": "Request Timeout"}, status_code=408, headers={"Connection": "close"})
        read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=read_timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError:
            return None, JSONResponse({"error": "Request Timeout"}, status_code=408, headers={"Connection": "close"})
        except ClientDisconnect:
            return None, JSONResponse({"error": "Client Disconnected"}, status_code=400, headers={"Connection": "close"})

        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream(stream_iter)
            return None, JSONResponse({"error": "Payload Too Large"}, status_code=413, headers={"Connection": "close"})
        buf.extend(chunk)

    return bytes(buf), None


async def get_accounts(request: Request) -> Response:
    if not await _acquire_slot():
        return JSONResponse(
            {"error": "Service Unavailable"},
            status_code=503,
            headers={"Connection": "close", "Retry-After": "1"},
        )
    try:
        try:
            accounts = await asyncio.to_thread(_db_list_accounts)
            return JSONResponse(accounts, status_code=200)
        except sqlite3.OperationalError:
            return JSONResponse(
                {"error": "database busy"},
                status_code=503,
                headers={"Connection": "close", "Retry-After": "1"},
            )
    finally:
        assert _concurrency_sem is not None
        _concurrency_sem.release()


async def post_transfer(request: Request) -> Response:
    if not await _acquire_slot():
        return JSONResponse(
            {"error": "Service Unavailable"},
            status_code=503,
            headers={"Connection": "close", "Retry-After": "1"},
        )
    try:
        body_bytes, err_resp = await _read_bounded_body(request, MAX_INGRESS_BYTES)
        if err_resp is not None:
            return err_resp

        assert body_bytes is not None
        try:
            payload = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

        if not isinstance(payload, dict):
            return JSONResponse({"error": "JSON object expected"}, status_code=400)

        from_id = payload.get("from_id")
        to_id = payload.get("to_id")
        amount = payload.get("amount")

        if (
            isinstance(from_id, bool)
            or not isinstance(from_id, int)
            or isinstance(to_id, bool)
            or not isinstance(to_id, int)
            or isinstance(amount, bool)
            or not isinstance(amount, int)
        ):
            return JSONResponse({"error": "from_id, to_id, and amount must be integers"}, status_code=400)

        if amount <= 0 or from_id == to_id:
            return JSONResponse({"error": "amount must be positive and accounts must differ"}, status_code=400)

        idempotency_key = request.headers.get("idempotency-key")
        if idempotency_key is not None:
            idempotency_key = idempotency_key.strip() or None

        status_code, resp_body = await asyncio.to_thread(
            _db_execute_transfer,
            from_id,
            to_id,
            amount,
            idempotency_key,
        )
        headers = {"Connection": "close", "Retry-After": "1"} if status_code in (429, 503) else None
        return Response(
            content=resp_body,
            status_code=status_code,
            media_type="application/json",
            headers=headers,
        )
    finally:
        assert _concurrency_sem is not None
        _concurrency_sem.release()


async def post_import(request: Request) -> Response:
    if not await _acquire_slot():
        return JSONResponse(
            {"error": "Service Unavailable"},
            status_code=503,
            headers={"Connection": "close", "Retry-After": "1"},
        )
    spool: tempfile.SpooledTemporaryFile[bytes] | None = None
    try:
        content_length_hdr = request.headers.get("content-length")
        if content_length_hdr is not None:
            try:
                declared_len = int(content_length_hdr)
            except ValueError:
                return JSONResponse({"error": "Invalid Content-Length"}, status_code=400, headers={"Connection": "close"})
            if declared_len < 0:
                return JSONResponse({"error": "Invalid Content-Length"}, status_code=400, headers={"Connection": "close"})
            if declared_len > MAX_INGRESS_BYTES:
                return JSONResponse({"error": "Payload Too Large"}, status_code=413, headers={"Connection": "close"})

        spool = tempfile.SpooledTemporaryFile(max_size=262_144, mode="w+b")
        line_buf = bytearray()
        bytes_read = 0
        transfer_count = 0
        seen_non_empty = False
        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        stream_iter = request.stream().__aiter__()

        while True:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                return JSONResponse({"error": "Request Timeout"}, status_code=408, headers={"Connection": "close"})
            read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=read_timeout)
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return JSONResponse({"error": "Request Timeout"}, status_code=408, headers={"Connection": "close"})
            except ClientDisconnect:
                return JSONResponse({"error": "Client Disconnected"}, status_code=400, headers={"Connection": "close"})

            if not chunk:
                continue

            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                await _drain_stream(stream_iter)
                return JSONResponse({"error": "Payload Too Large"}, status_code=413, headers={"Connection": "close"})

            start = 0
            while True:
                nl_idx = chunk.find(b"\n", start)
                if nl_idx == -1:
                    tail = chunk[start:]
                    if len(line_buf) + len(tail) > MAX_LINE_BYTES:
                        await _drain_stream(stream_iter)
                        return JSONResponse({"error": "CSV line too long"}, status_code=400, headers={"Connection": "close"})
                    line_buf.extend(tail)
                    break

                segment = chunk[start:nl_idx]
                if len(line_buf) + len(segment) > MAX_LINE_BYTES:
                    await _drain_stream(stream_iter)
                    return JSONResponse({"error": "CSV line too long"}, status_code=400, headers={"Connection": "close"})
                line_buf.extend(segment)
                try:
                    parsed = _parse_csv_line(bytes(line_buf), not seen_non_empty)
                except (UnicodeDecodeError, ValueError) as exc:
                    await _drain_stream(stream_iter)
                    return JSONResponse({"error": f"Invalid CSV line: {exc}"}, status_code=400, headers={"Connection": "close"})
                if line_buf.strip():
                    seen_non_empty = True
                line_buf.clear()
                if parsed is not None:
                    spool.write(TRANSFER_STRUCT.pack(*parsed))
                    transfer_count += 1
                start = nl_idx + 1

        if line_buf:
            try:
                parsed = _parse_csv_line(bytes(line_buf), not seen_non_empty)
            except (UnicodeDecodeError, ValueError) as exc:
                return JSONResponse({"error": f"Invalid CSV line: {exc}"}, status_code=400, headers={"Connection": "close"})
            if parsed is not None:
                spool.write(TRANSFER_STRUCT.pack(*parsed))
                transfer_count += 1

        if transfer_count == 0:
            return JSONResponse({"status": "ok", "imported": 0}, status_code=200)

        status_code, resp_body = await asyncio.to_thread(_db_execute_import, spool, transfer_count)
        headers = {"Connection": "close", "Retry-After": "1"} if status_code in (429, 503) else None
        return Response(
            content=resp_body,
            status_code=status_code,
            media_type="application/json",
            headers=headers,
        )
    finally:
        if spool is not None:
            try:
                spool.close()
            except OSError:
                pass
        assert _concurrency_sem is not None
        _concurrency_sem.release()


async def _on_startup() -> None:
    global _concurrency_sem
    _concurrency_sem = asyncio.Semaphore(MAX_CONCURRENCY)
    await asyncio.to_thread(init_db, _db_path_global)


app = Starlette(
    routes=[
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ],
    on_startup=[_on_startup],
)


def main() -> None:
    global _db_path_global
    parser = argparse.ArgumentParser(description="Multi-Account Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="TCP port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="Path to SQLite database file")
    args = parser.parse_args()

    _db_path_global = args.db
    init_db(_db_path_global)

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
