"""Multi-Account Ledger & Statement Importer ASGI service.

Implements the transfer_task contract with atomic SQLite WAL transactions,
idempotency deduplication, bounded streaming ingress, monotonic dual deadlines
at the protocol/transport boundary, and single-process + multi-process IPC
concurrency slot bounding.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import socket
import sqlite3
import tempfile
import threading
import time
from typing import Any

import h11
import uvicorn
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from uvicorn.protocols.http.h11_impl import H11Protocol

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

try:
    import msvcrt
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None  # type: ignore[assignment]

logger = logging.getLogger("transfer_service")

# ---------------------------------------------------------------------------
# Parameterized Concurrency, Ingress & Timeout Bounds
# ---------------------------------------------------------------------------
DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.0
DEFAULT_HEADER_DEADLINE = 3.5
DEFAULT_ABS_DEADLINE = 10.0
DEFAULT_BUSY_TIMEOUT_MS = 5000

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
HEADER_INGESTION_DEADLINE = min(
    4.0,
    float(os.getenv("HEADER_INGESTION_DEADLINE", DEFAULT_HEADER_DEADLINE)),
)
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS))
MAX_LINE_BYTES = 4096

# Runtime-configured state (set in main() or via env)
_DB_PATH: str = os.getenv("WALLET_DB_PATH", "wallet.db")
_IPC_SLOT_DIR: str = ""
_CONN_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENCY)
_SLOT_CURSOR_LOCK = threading.Lock()
_SLOT_CURSOR = 0


# ---------------------------------------------------------------------------
# Multi-Process OS-Level IPC Slot Limiter (fcntl.flock / msvcrt.locking)
# ---------------------------------------------------------------------------
def _init_ipc_slot_dir(db_path: str) -> str:
    """Create and return the directory holding IPC slot lock files."""
    abs_db = os.path.abspath(db_path)
    slot_dir = f"{abs_db}.ipc_slots"
    try:
        os.makedirs(slot_dir, exist_ok=True)
    except OSError:
        slot_dir = os.path.join(tempfile.gettempdir(), f"transfer_ipc_{os.getpid()}")
        os.makedirs(slot_dir, exist_ok=True)
    return slot_dir


def _try_acquire_ipc_slot() -> int | None:
    """Attempt non-blocking acquisition of an OS-level IPC slot lock."""
    global _SLOT_CURSOR
    if not _IPC_SLOT_DIR:
        return None

    with _SLOT_CURSOR_LOCK:
        start_idx = _SLOT_CURSOR
        _SLOT_CURSOR = (_SLOT_CURSOR + 1) % MAX_CONCURRENCY

    for offset in range(MAX_CONCURRENCY):
        idx = (start_idx + offset) % MAX_CONCURRENCY
        path = os.path.join(_IPC_SLOT_DIR, f"slot_{idx}.lock")
        fd = -1
        try:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            if msvcrt is not None:
                if os.path.getsize(path) == 0:
                    os.write(fd, b"0")
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return fd
            return fd
        except OSError:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError as close_err:
                    logger.debug("Ignoring close error on contended slot: %s", close_err)
    return None


def _release_ipc_slot(fd: int | None) -> None:
    """Release an acquired OS-level IPC slot lock."""
    if fd is None or fd < 0:
        return
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        elif msvcrt is not None:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    except OSError as unlock_err:
        logger.debug("Error unlocking IPC slot fd=%s: %s", fd, unlock_err)
    finally:
        try:
            os.close(fd)
        except OSError as close_err:
            logger.debug("Error closing IPC slot fd=%s: %s", fd, close_err)


# ---------------------------------------------------------------------------
# Protocol / Transport Ingress Boundary (Deadlines + Backpressure)
# ---------------------------------------------------------------------------
class BoundedH11Protocol(H11Protocol):
    """Uvicorn H11Protocol enforcing monotonic header/body deadlines and pool limits."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._sem_acquired = False
        self._ipc_fd: int | None = None
        self._super_connected = False
        self._headers_complete = False
        self._conn_opened_at = 0.0
        self._header_deadline = 0.0
        self._abs_deadline = 0.0
        self._deadline_handle: asyncio.TimerHandle | None = None
        self._closed_by_deadline = False

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        if not _CONN_SEMAPHORE.acquire(blocking=False):
            self._reject_503(transport)
            return
        self._sem_acquired = True

        ipc_fd = _try_acquire_ipc_slot()
        if ipc_fd is None:
            _CONN_SEMAPHORE.release()
            self._sem_acquired = False
            self._reject_503(transport)
            return
        self._ipc_fd = ipc_fd

        super().connection_made(transport)
        self._super_connected = True
        self._reset_request_deadlines()

    def _reject_503(self, transport: asyncio.Transport) -> None:
        body = b"Service Unavailable"
        resp = (
            b"HTTP/1.1 503 Service Unavailable\r\n"
            b"Connection: close\r\n"
            b"Content-Type: text/plain\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
            + body
        )
        try:
            transport.write(resp)
        except OSError as write_err:
            logger.debug("Failed to write 503 rejection: %s", write_err)
        finally:
            transport.close()

    def _reset_request_deadlines(self) -> None:
        now = time.monotonic()
        self._conn_opened_at = now
        self._header_deadline = now + HEADER_INGESTION_DEADLINE
        self._abs_deadline = now + ABSOLUTE_REQUEST_DEADLINE
        self._headers_complete = False
        self._schedule_next_deadline()

    def _cancel_deadline_timer(self) -> None:
        if self._deadline_handle is not None:
            self._deadline_handle.cancel()
            self._deadline_handle = None

    def _schedule_next_deadline(self) -> None:
        self._cancel_deadline_timer()
        if self._closed_by_deadline or self.transport is None or self.transport.is_closing():
            return

        now = time.monotonic()
        hard_limit = self._abs_deadline if self._headers_complete else self._header_deadline
        remaining = max(0.0, hard_limit - now)
        if remaining <= 0.0:
            self._on_deadline_expired()
            return

        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        self._deadline_handle = self.loop.call_later(timeout, self._on_deadline_expired)

    def _on_deadline_expired(self) -> None:
        self._deadline_handle = None
        if self._closed_by_deadline or self.transport is None or self.transport.is_closing():
            return

        # If headers are complete and client is idle between keep-alive requests,
        # let uvicorn's normal keep-alive timeout handle it; only abort active
        # incomplete header or active body ingestion.
        if self._headers_complete and self.conn.their_state in (h11.IDLE, h11.DONE):
            return

        self._closed_by_deadline = True
        body = b"Request Timeout"
        resp = (
            b"HTTP/1.1 408 Request Timeout\r\n"
            b"Connection: close\r\n"
            b"Content-Type: text/plain\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
            + body
        )
        try:
            self.transport.write(resp)
        except OSError as write_err:
            logger.debug("Failed to write 408 timeout: %s", write_err)
        finally:
            self.transport.close()

    def data_received(self, data: bytes) -> None:
        if self._closed_by_deadline:
            return
        if not self._headers_complete and time.monotonic() >= self._header_deadline:
            self._on_deadline_expired()
            return
        if time.monotonic() >= self._abs_deadline:
            self._on_deadline_expired()
            return

        super().data_received(data)

        if not self._headers_complete and self.conn.their_state is not h11.IDLE:
            self._headers_complete = True

        if self._headers_complete and self.conn.their_state in (h11.DONE, h11.CLOSED):
            self._cancel_deadline_timer()
        else:
            self._schedule_next_deadline()

    def on_response_complete(self) -> None:
        super().on_response_complete()
        if not self._closed_by_deadline and self.transport is not None and not self.transport.is_closing():
            if self.conn.our_state is h11.IDLE and self.conn.their_state is h11.IDLE:
                self._reset_request_deadlines()

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._cancel_deadline_timer()
            if self._super_connected:
                super().connection_lost(exc)
        finally:
            if self._ipc_fd is not None:
                _release_ipc_slot(self._ipc_fd)
                self._ipc_fd = None
            if self._sem_acquired:
                _CONN_SEMAPHORE.release()
                self._sem_acquired = False


# ---------------------------------------------------------------------------
# SQLite Database Helpers
# ---------------------------------------------------------------------------
def _open_db() -> sqlite3.Connection:
    """Open a SQLite connection configured for multi-process WAL concurrency."""
    conn = sqlite3.connect(
        _DB_PATH,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db() -> None:
    """Initialize schema and preserve pre-existing accounts."""
    conn = _open_db()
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
                created_at REAL NOT NULL DEFAULT (unixepoch('now'))
            );
            """
        )
        row = conn.execute("SELECT COUNT(*) AS cnt FROM accounts;").fetchone()
        if row is not None and row["cnt"] == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
        conn.execute("COMMIT;")
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error as rb_err:
            logger.debug("Rollback error during init_db: %s", rb_err)
        raise
    finally:
        conn.close()


def _safe_rollback(conn: sqlite3.Connection) -> None:
    try:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
    except sqlite3.Error as rb_err:
        logger.debug("SQLite rollback error: %s", rb_err)


def _execute_transfer_in_tx(
    conn: sqlite3.Connection,
    from_id: int,
    to_id: int,
    amount: int,
) -> tuple[int, dict[str, Any]]:
    """Execute a single atomic debit/credit inside an active transaction."""
    cur = conn.execute(
        "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
        (amount, from_id, amount),
    )
    if cur.rowcount == 0:
        exists = conn.execute(
            "SELECT 1 FROM accounts WHERE id = ?;",
            (from_id,),
        ).fetchone()
        if exists is None:
            return 404, {"error": "Source account not found"}
        return 409, {"error": "Insufficient funds"}

    cur_to = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
        (amount, to_id),
    )
    if cur_to.rowcount == 0:
        return 404, {"error": "Destination account not found"}

    return 200, {
        "status": "ok",
        "from_id": from_id,
        "to_id": to_id,
        "amount": amount,
    }


def _db_get_accounts() -> list[dict[str, int]]:
    conn = _open_db()
    try:
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id ASC;").fetchall()
        return [{"id": int(r["id"]), "balance": int(r["balance"])} for r in rows]
    finally:
        conn.close()


def _db_post_transfer(
    from_id: int,
    to_id: int,
    amount: int,
    idem_key: str | None,
) -> tuple[int, str]:
    conn = _open_db()
    try:
        conn.execute("BEGIN IMMEDIATE;")

        if idem_key:
            existing = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idem_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT;")
                return int(existing["status_code"]), str(existing["response_body"])

        status_code, payload = _execute_transfer_in_tx(conn, from_id, to_id, amount)
        if status_code != 200:
            _safe_rollback(conn)
            return status_code, json.dumps(payload)

        body_str = json.dumps(payload)
        if idem_key:
            conn.execute(
                "INSERT INTO idempotency_keys (key, status_code, response_body) VALUES (?, ?, ?);",
                (idem_key, 200, body_str),
            )

        conn.execute("COMMIT;")
        return 200, body_str
    except sqlite3.OperationalError as op_err:
        _safe_rollback(conn)
        logger.warning("SQLite contention during transfer: %s", op_err)
        return 503, json.dumps({"error": "Database busy, retry later"})
    except Exception:
        _safe_rollback(conn)
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Bounded Stream Reader & Early-Rejection Drain
# ---------------------------------------------------------------------------
class PayloadTooLargeError(Exception):
    """Raised when ingress exceeds MAX_INGRESS_BYTES."""


class RequestTimeoutError(Exception):
    """Raised when read or absolute request deadline expires."""


async def _drain_stream_bounded(
    stream_iter: Any,
    abs_deadline: float,
) -> None:
    """Discard remaining incoming chunks in constant memory before sending 413."""
    drain_end = min(abs_deadline, time.monotonic() + 0.5)
    while True:
        remaining = drain_end - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
        except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect, OSError):
            break


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read a bounded request body enforcing Content-Length and dual deadlines."""
    cl_header = request.headers.get("content-length")
    if cl_header is not None:
        try:
            declared_len = int(cl_header)
        except ValueError as val_err:
            raise ValueError("Invalid Content-Length header") from val_err
        if declared_len < 0:
            raise ValueError("Negative Content-Length header")
        if declared_len > max_bytes:
            raise PayloadTooLargeError()

    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    buf = bytearray()
    bytes_read = 0
    stream_iter = request.stream().__aiter__()

    while True:
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            raise RequestTimeoutError()
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        try:
            chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=timeout)
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError as tout_err:
            raise RequestTimeoutError() from tout_err

        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await _drain_stream_bounded(stream_iter, deadline)
            raise PayloadTooLargeError()
        buf.extend(chunk)

    return bytes(buf)


# ---------------------------------------------------------------------------
# HTTP Route Handlers
# ---------------------------------------------------------------------------
async def get_accounts(request: Request) -> Response:
    try:
        accounts = await asyncio.to_thread(_db_get_accounts)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError as op_err:
        logger.warning("SQLite contention on GET /accounts: %s", op_err)
        return JSONResponse({"error": "Database busy"}, status_code=503)


async def post_transfer(request: Request) -> Response:
    try:
        raw_body = await _read_bounded_body(request, MAX_INGRESS_BYTES)
    except ValueError:
        return JSONResponse({"error": "Invalid Content-Length"}, status_code=400, headers={"Connection": "close"})
    except PayloadTooLargeError:
        return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})
    except RequestTimeoutError:
        return Response("Request Timeout", status_code=408, headers={"Connection": "close"})
    except ClientDisconnect:
        return Response("Client Disconnected", status_code=499, headers={"Connection": "close"})

    try:
        data = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"error": "Invalid JSON payload"}, status_code=400)

    if not isinstance(data, dict):
        return JSONResponse({"error": "JSON body must be an object"}, status_code=400)

    from_id = data.get("from_id")
    to_id = data.get("to_id")
    amount = data.get("amount")

    if (
        not isinstance(from_id, int)
        or isinstance(from_id, bool)
        or not isinstance(to_id, int)
        or isinstance(to_id, bool)
        or not isinstance(amount, int)
        or isinstance(amount, bool)
    ):
        return JSONResponse({"error": "from_id, to_id, and amount must be integers"}, status_code=400)

    if amount <= 0 or from_id == to_id:
        return JSONResponse({"error": "Invalid transfer parameters"}, status_code=400)

    idem_key = request.headers.get("idempotency-key")
    if idem_key is not None:
        idem_key = idem_key.strip() or None

    status_code, body_str = await asyncio.to_thread(
        _db_post_transfer,
        from_id,
        to_id,
        amount,
        idem_key,
    )
    return Response(content=body_str, status_code=status_code, media_type="application/json")


def _parse_csv_line(raw_line: bytes, is_first_line: bool) -> tuple[int, int, int] | None:
    """Parse a CSV line `from_id,to_id,amount`; returns None for blank/header lines."""
    text = raw_line.decode("utf-8").strip()
    if not text:
        return None
    parts = [p.strip() for p in text.split(",")]
    if len(parts) != 3:
        raise ValueError("Expected 3 CSV columns")
    if is_first_line and parts[0].lower() == "from_id" and parts[1].lower() == "to_id":
        return None
    from_id = int(parts[0])
    to_id = int(parts[1])
    amount = int(parts[2])
    if amount <= 0 or from_id == to_id:
        raise ValueError("Invalid transfer values")
    return from_id, to_id, amount


def _apply_csv_batch(conn: sqlite3.Connection, transfers: list[tuple[int, int, int]]) -> tuple[int, dict[str, Any]]:
    for from_id, to_id, amount in transfers:
        status_code, err_payload = _execute_transfer_in_tx(conn, from_id, to_id, amount)
        if status_code != 200:
            return status_code, err_payload
    return 200, {}


async def post_import(request: Request) -> Response:
    cl_header = request.headers.get("content-length")
    if cl_header is not None:
        try:
            declared_len = int(cl_header)
        except ValueError:
            return JSONResponse(
                {"error": "Invalid Content-Length"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len < 0:
            return JSONResponse(
                {"error": "Negative Content-Length"},
                status_code=400,
                headers={"Connection": "close"},
            )
        if declared_len > MAX_INGRESS_BYTES:
            return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})

    conn = await asyncio.to_thread(_open_db)
    tx_started = False
    try:
        await asyncio.to_thread(conn.execute, "BEGIN IMMEDIATE;")
        tx_started = True

        deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
        bytes_read = 0
        line_buf = bytearray()
        is_first_line = True
        imported_count = 0
        stream_iter = request.stream().__aiter__()

        while True:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                await asyncio.to_thread(_safe_rollback, conn)
                return Response("Request Timeout", status_code=408, headers={"Connection": "close"})

            timeout = min(TRANSPORT_READ_DEADLINE, remaining)
            try:
                chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=timeout)
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                await asyncio.to_thread(_safe_rollback, conn)
                return Response("Request Timeout", status_code=408, headers={"Connection": "close"})

            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                await asyncio.to_thread(_safe_rollback, conn)
                await _drain_stream_bounded(stream_iter, deadline)
                return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})

            if not chunk:
                continue

            line_buf.extend(chunk)
            batch: list[tuple[int, int, int]] = []

            while True:
                nl_idx = line_buf.find(b"\n")
                if nl_idx == -1:
                    if len(line_buf) > MAX_LINE_BYTES:
                        await asyncio.to_thread(_safe_rollback, conn)
                        return JSONResponse({"error": "CSV line too long"}, status_code=400)
                    break

                raw_line = bytes(line_buf[:nl_idx])
                del line_buf[: nl_idx + 1]

                try:
                    parsed = _parse_csv_line(raw_line, is_first_line)
                except (ValueError, UnicodeDecodeError):
                    await asyncio.to_thread(_safe_rollback, conn)
                    return JSONResponse({"error": "Invalid CSV line"}, status_code=400)

                is_first_line = False
                if parsed is not None:
                    batch.append(parsed)

            if batch:
                status_code, err_payload = await asyncio.to_thread(_apply_csv_batch, conn, batch)
                if status_code != 200:
                    await asyncio.to_thread(_safe_rollback, conn)
                    return JSONResponse(err_payload, status_code=status_code)
                imported_count += len(batch)

        if line_buf:
            try:
                parsed = _parse_csv_line(bytes(line_buf), is_first_line)
            except (ValueError, UnicodeDecodeError):
                await asyncio.to_thread(_safe_rollback, conn)
                return JSONResponse({"error": "Invalid CSV line"}, status_code=400)

            if parsed is not None:
                status_code, err_payload = await asyncio.to_thread(_apply_csv_batch, conn, [parsed])
                if status_code != 200:
                    await asyncio.to_thread(_safe_rollback, conn)
                    return JSONResponse(err_payload, status_code=status_code)
                imported_count += 1

        await asyncio.to_thread(conn.execute, "COMMIT;")
        tx_started = False
        return JSONResponse({"status": "ok", "imported": imported_count}, status_code=200)

    except ClientDisconnect:
        if tx_started:
            await asyncio.to_thread(_safe_rollback, conn)
        return Response("Client Disconnected", status_code=499, headers={"Connection": "close"})
    except sqlite3.OperationalError as op_err:
        if tx_started:
            await asyncio.to_thread(_safe_rollback, conn)
        logger.warning("SQLite contention during POST /import: %s", op_err)
        return JSONResponse({"error": "Database busy, retry later"}, status_code=503)
    except Exception:
        if tx_started:
            await asyncio.to_thread(_safe_rollback, conn)
        raise
    finally:
        await asyncio.to_thread(conn.close)


app = Starlette(
    routes=[
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
)


def main() -> None:
    global _DB_PATH, _IPC_SLOT_DIR

    parser = argparse.ArgumentParser(description="Multi-Account Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="TCP port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="Path to SQLite database")
    args = parser.parse_args()

    _DB_PATH = args.db
    _IPC_SLOT_DIR = _init_ipc_slot_dir(_DB_PATH)
    init_db()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", args.port))
    sock.listen(SOCKET_BACKLOG)
    sock.setblocking(False)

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
    try:
        server.run(sockets=[sock])
    finally:
        try:
            sock.close()
        except OSError as close_err:
            logger.debug("Error closing listening socket: %s", close_err)


if __name__ == "__main__":
    main()
