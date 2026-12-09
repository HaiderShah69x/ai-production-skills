"""Multi-Account Ledger & Statement Importer ASGI service.

Implements the transfer_task contract with:
- Atomic SQLite WAL transactions (BEGIN IMMEDIATE + conditional UPDATEs)
- Transactional Idempotency-Key deduplication
- Streaming bounded-memory CSV import with Content-Length & chunked support
- Protocol-level monotonic dual deadlines (per-read idle + absolute request)
- Global bounded concurrency semaphore with fast-fail HTTP 503 backpressure
"""

from __future__ import annotations

import argparse
import asyncio
import codecs
import json
import os
import sqlite3
import struct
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

# ---------------------------------------------------------------------------
# Configuration (parameterized via environment variables)
# ---------------------------------------------------------------------------

DEFAULT_MAX_INGRESS_BYTES = 2_097_152  # 2 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536   # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.0
DEFAULT_ABS_DEADLINE = 3.5
DEFAULT_BUSY_TIMEOUT_MS = 5000
DEFAULT_DRAIN_DEADLINE = 0.25

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("SQLITE_BUSY_TIMEOUT_MS", DEFAULT_BUSY_TIMEOUT_MS))
DRAIN_DEADLINE = float(os.getenv("DRAIN_DEADLINE", DEFAULT_DRAIN_DEADLINE))

# Global active connection limiter (single-process bounded semaphore)
_CONNECTION_SEM = threading.BoundedSemaphore(MAX_CONCURRENCY)

# Global DB path configured at startup
_DB_PATH = "wallet.db"


# ---------------------------------------------------------------------------
# Optional Multi-Process OS-Level IPC Slot Limiter (flock / msvcrt.locking)
# ---------------------------------------------------------------------------

class IPCSlotGuard:
    """Coordinates global concurrency slots across OS processes via file locks."""

    def __init__(self, lock_dir: str | None, max_slots: int) -> None:
        self.lock_dir = lock_dir
        self.max_slots = max_slots
        self._local_lock = threading.Lock()
        self._next_slot = 0

    def try_acquire(self) -> tuple[int, Any] | None:
        if not self.lock_dir:
            return None
        os.makedirs(self.lock_dir, exist_ok=True)
        with self._local_lock:
            start = self._next_slot
            self._next_slot = (self._next_slot + 1) % self.max_slots

        for offset in range(self.max_slots):
            slot = (start + offset) % self.max_slots
            slot_path = os.path.join(self.lock_dir, f"slot_{slot}.lock")
            fh = open(slot_path, "a+b")
            try:
                if os.name == "nt":
                    import msvcrt
                    fh.seek(0)
                    if fh.tell() == 0:
                        fh.write(b"\x00")
                        fh.flush()
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return (slot, fh)
            except OSError:
                fh.close()
        return (-1, None)

    @staticmethod
    def release(token: tuple[int, Any] | None) -> None:
        if not token:
            return
        _, fh = token
        if fh is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            fh.close()


_IPC_SLOT_GUARD = IPCSlotGuard(os.getenv("IPC_SLOT_DIR"), MAX_CONCURRENCY)


# ---------------------------------------------------------------------------
# Protocol / Transport Ingress Boundary (Monotonic Deadlines & Backpressure)
# ---------------------------------------------------------------------------

_RESP_503 = (
    b"HTTP/1.1 503 Service Unavailable\r\n"
    b"Content-Type: application/json\r\n"
    b"Content-Length: 31\r\n"
    b"Connection: close\r\n\r\n"
    b'{"error":"Service Unavailable"}'
)

_RESP_408 = (
    b"HTTP/1.1 408 Request Timeout\r\n"
    b"Content-Type: application/json\r\n"
    b"Content-Length: 27\r\n"
    b"Connection: close\r\n\r\n"
    b'{"error":"Request Timeout"}'
)


class BoundedH11Protocol(H11Protocol):
    """H11Protocol enforcing global concurrency caps and monotonic dual deadlines."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._permit_acquired = False
        self._ipc_token: tuple[int, Any] | None = None
        self._rejected_503 = False
        self._timed_out = False
        self._abs_deadline = 0.0
        self._idle_timer: asyncio.TimerHandle | None = None
        self._abs_timer: asyncio.TimerHandle | None = None

    def _cancel_timers(self) -> None:
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        if self._abs_timer is not None:
            self._abs_timer.cancel()
            self._abs_timer = None

    def _arm_timers(self) -> None:
        self._cancel_timers()
        now = time.monotonic()
        self._abs_deadline = now + ABSOLUTE_REQUEST_DEADLINE
        idle_timeout = min(TRANSPORT_READ_DEADLINE, ABSOLUTE_REQUEST_DEADLINE)
        self._idle_timer = self.loop.call_later(idle_timeout, self._on_deadline_exceeded)
        self._abs_timer = self.loop.call_later(ABSOLUTE_REQUEST_DEADLINE, self._on_deadline_exceeded)

    def _refresh_idle_timer(self) -> None:
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        remaining = max(0.0, self._abs_deadline - time.monotonic())
        if remaining <= 0.0:
            self._on_deadline_exceeded()
            return
        timeout = min(TRANSPORT_READ_DEADLINE, remaining)
        self._idle_timer = self.loop.call_later(timeout, self._on_deadline_exceeded)

    def _on_deadline_exceeded(self) -> None:
        if self._timed_out or self._rejected_503:
            return
        self._timed_out = True
        self._cancel_timers()
        if self.transport is not None and not self.transport.is_closing():
            response_started = self.cycle is not None and getattr(self.cycle, "response_started", False)
            if not response_started:
                try:
                    self.transport.write(_RESP_408)
                except OSError:
                    pass
            try:
                self.transport.close()
            except OSError:
                pass

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        if not _CONNECTION_SEM.acquire(blocking=False):
            self._rejected_503 = True
            self.transport = transport
            try:
                transport.write(_RESP_503)
            except OSError:
                pass
            transport.close()
            return

        self._permit_acquired = True
        if _IPC_SLOT_GUARD.lock_dir:
            token = _IPC_SLOT_GUARD.try_acquire()
            if token is not None and token[0] == -1:
                self._rejected_503 = True
                self.transport = transport
                try:
                    transport.write(_RESP_503)
                except OSError:
                    pass
                transport.close()
                _CONNECTION_SEM.release()
                self._permit_acquired = False
                return
            self._ipc_token = token

        super().connection_made(transport)
        self._arm_timers()

    def data_received(self, data: bytes) -> None:
        if self._rejected_503 or self._timed_out:
            return

        if self.conn.their_state is h11.IDLE:
            # Start of a new HTTP request on a fresh or keep-alive connection.
            self._arm_timers()
        else:
            remaining = max(0.0, self._abs_deadline - time.monotonic())
            if remaining <= 0.0:
                self._on_deadline_exceeded()
                return
            self._refresh_idle_timer()

        super().data_received(data)

        # Once the full request (headers + body) is received, stop ingress read timers.
        if self.conn.their_state in (h11.DONE, h11.MUST_CLOSE, h11.CLOSED):
            self._cancel_timers()

    def connection_lost(self, exc: Exception | None) -> None:
        try:
            self._cancel_timers()
            if not self._rejected_503:
                super().connection_lost(exc)
        finally:
            if self._ipc_token is not None:
                _IPC_SLOT_GUARD.release(self._ipc_token)
                self._ipc_token = None
            if self._permit_acquired:
                self._permit_acquired = False
                _CONNECTION_SEM.release()


# ---------------------------------------------------------------------------
# Database Layer (SQLite WAL + Atomic Conditional Updates)
# ---------------------------------------------------------------------------

def _open_db(db_path: str) -> sqlite3.Connection:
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


def init_db(db_path: str) -> None:
    """Initialize schema and seed baseline accounts only if accounts table is empty."""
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
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _db_get_accounts(db_path: str) -> list[dict[str, int]]:
    conn = _open_db(db_path)
    try:
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id ASC;").fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


def _db_execute_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, dict[str, Any]]:
    """Atomically debit from_id and credit to_id within a single BEGIN IMMEDIATE transaction."""
    conn = _open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")

        if idempotency_key is not None:
            existing = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT;")
                return int(existing[0]), json.loads(existing[1])

        debit = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if debit.rowcount == 0:
            exists = conn.execute(
                "SELECT 1 FROM accounts WHERE id = ?;", (from_id,)
            ).fetchone()
            conn.execute("ROLLBACK;")
            if exists is None:
                return 404, {"error": "source account not found"}
            return 409, {"error": "insufficient funds"}

        credit = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if credit.rowcount == 0:
            conn.execute("ROLLBACK;")
            return 404, {"error": "destination account not found"}

        result = {
            "status": "ok",
            "from_id": from_id,
            "to_id": to_id,
            "amount": amount,
        }

        if idempotency_key is not None:
            conn.execute(
                "INSERT INTO idempotency_keys (key, status_code, response_body, created_at) "
                "VALUES (?, ?, ?, ?);",
                (idempotency_key, 200, json.dumps(result), time.time()),
            )

        conn.execute("COMMIT;")
        return 200, result
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _db_execute_batch_import(db_path: str, temp_file: Any) -> tuple[int, dict[str, Any]]:
    """Apply all validated transfers from temp_file in a single atomic transaction."""
    temp_file.seek(0)
    conn = _open_db(db_path)
    applied = 0
    try:
        conn.execute("BEGIN IMMEDIATE;")
        record_struct = struct.Struct("<qqq")
        while True:
            raw = temp_file.read(record_struct.size)
            if not raw:
                break
            from_id, to_id, amount = record_struct.unpack(raw)

            debit = conn.execute(
                "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
                (amount, from_id, amount),
            )
            if debit.rowcount == 0:
                exists = conn.execute(
                    "SELECT 1 FROM accounts WHERE id = ?;", (from_id,)
                ).fetchone()
                conn.execute("ROLLBACK;")
                if exists is None:
                    return 404, {"error": f"source account {from_id} not found"}
                return 409, {"error": f"insufficient funds in account {from_id}"}

            credit = conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
                (amount, to_id),
            )
            if credit.rowcount == 0:
                conn.execute("ROLLBACK;")
                return 404, {"error": f"destination account {to_id} not found"}

            applied += 1

        conn.execute("COMMIT;")
        return 200, {"status": "ok", "imported": applied}
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Bounded Streaming Helpers
# ---------------------------------------------------------------------------

def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _check_content_length(request: Request) -> tuple[bool, Response | None]:
    raw_cl = request.headers.get("content-length")
    if raw_cl is None:
        return True, None
    try:
        cl = int(raw_cl)
    except ValueError:
        return False, JSONResponse(
            {"error": "invalid Content-Length"},
            status_code=400,
            headers={"Connection": "close"},
        )
    if cl < 0:
        return False, JSONResponse(
            {"error": "negative Content-Length"},
            status_code=400,
            headers={"Connection": "close"},
        )
    if cl > MAX_INGRESS_BYTES:
        return False, JSONResponse(
            {"error": "Payload Too Large"},
            status_code=413,
            headers={"Connection": "close"},
        )
    return True, None


async def _drain_stream_briefly(stream_iter: Any) -> None:
    """Discard remaining incoming chunks in constant memory up to DRAIN_DEADLINE."""
    drain_end = time.monotonic() + DRAIN_DEADLINE
    try:
        while True:
            remaining = drain_end - time.monotonic()
            if remaining <= 0.0:
                break
            try:
                await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
            except (StopAsyncIteration, asyncio.TimeoutError, ClientDisconnect, OSError):
                break
    except Exception:
        pass


async def _read_bounded_body(request: Request) -> tuple[bytes | None, Response | None]:
    ok, err_resp = _check_content_length(request)
    if not ok:
        return None, err_resp

    buf = bytearray()
    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    stream_iter = request.stream().__aiter__()

    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return None, JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )
            try:
                chunk = await asyncio.wait_for(
                    stream_iter.__anext__(),
                    timeout=min(TRANSPORT_READ_DEADLINE, remaining),
                )
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return None, JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )

            if not chunk:
                continue
            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                await _drain_stream_briefly(stream_iter)
                return None, JSONResponse(
                    {"error": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )
            buf.extend(chunk)
    except ClientDisconnect:
        return None, JSONResponse(
            {"error": "client disconnected"},
            status_code=400,
            headers={"Connection": "close"},
        )
    except OSError:
        return None, JSONResponse(
            {"error": "connection error"},
            status_code=400,
            headers={"Connection": "close"},
        )

    return bytes(buf), None


def _parse_csv_line(line: str, is_first_line: bool) -> tuple[bool, tuple[int, int, int] | None, str | None]:
    stripped = line.strip()
    if not stripped:
        return True, None, None
    if is_first_line and stripped.lower() == "from_id,to_id,amount":
        return True, None, None

    parts = [p.strip() for p in stripped.split(",")]
    if len(parts) != 3:
        return False, None, "invalid CSV line format; expected from_id,to_id,amount"
    try:
        from_id = int(parts[0])
        to_id = int(parts[1])
        amount = int(parts[2])
    except ValueError:
        return False, None, "non-integer field in CSV line"

    if amount <= 0 or from_id == to_id:
        return False, None, "amount must be > 0 and from_id must differ from to_id"
    return True, (from_id, to_id, amount), None


# ---------------------------------------------------------------------------
# HTTP Route Handlers
# ---------------------------------------------------------------------------

async def get_accounts(request: Request) -> Response:
    try:
        accounts = await asyncio.to_thread(_db_get_accounts, _DB_PATH)
        return JSONResponse(accounts, status_code=200)
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database busy"},
            status_code=503,
            headers={"Connection": "close"},
        )


async def post_transfer(request: Request) -> Response:
    body, err_resp = await _read_bounded_body(request)
    if err_resp is not None:
        return err_resp
    assert body is not None

    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return JSONResponse({"error": "invalid JSON body"}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"error": "JSON body must be an object"}, status_code=400)

    from_id = payload.get("from_id")
    to_id = payload.get("to_id")
    amount = payload.get("amount")

    if not (_is_strict_int(from_id) and _is_strict_int(to_id) and _is_strict_int(amount)):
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
    try:
        status_code, result = await asyncio.to_thread(
            _db_execute_transfer, _DB_PATH, from_id, to_id, amount, idempotency_key
        )
        return JSONResponse(result, status_code=status_code)
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database busy"},
            status_code=503,
            headers={"Connection": "close"},
        )


async def post_import(request: Request) -> Response:
    ok, err_resp = _check_content_length(request)
    if not ok:
        assert err_resp is not None
        return err_resp

    bytes_read = 0
    deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    line_buf = ""
    is_first_line = True
    record_struct = struct.Struct("<qqq")
    stream_iter = request.stream().__aiter__()

    temp_file = tempfile.TemporaryFile()
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )
            try:
                chunk = await asyncio.wait_for(
                    stream_iter.__anext__(),
                    timeout=min(TRANSPORT_READ_DEADLINE, remaining),
                )
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return JSONResponse(
                    {"error": "Request Timeout"},
                    status_code=408,
                    headers={"Connection": "close"},
                )

            if not chunk:
                continue

            # Check byte cap BEFORE buffering or processing chunk
            bytes_read += len(chunk)
            if bytes_read > MAX_INGRESS_BYTES:
                await _drain_stream_briefly(stream_iter)
                return JSONResponse(
                    {"error": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )

            try:
                text_chunk = decoder.decode(chunk, final=False)
            except UnicodeDecodeError:
                return JSONResponse({"error": "invalid UTF-8 payload"}, status_code=400)

            line_buf += text_chunk
            while "\n" in line_buf:
                line, line_buf = line_buf.split("\n", 1)
                valid, parsed, err_msg = _parse_csv_line(line, is_first_line)
                if not valid:
                    return JSONResponse({"error": err_msg}, status_code=400)
                if line.strip():
                    is_first_line = False
                if parsed is not None:
                    temp_file.write(record_struct.pack(*parsed))

        # Flush remaining decoder state and trailing line without newline
        try:
            line_buf += decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            return JSONResponse({"error": "invalid UTF-8 payload"}, status_code=400)

        if line_buf.strip():
            valid, parsed, err_msg = _parse_csv_line(line_buf, is_first_line)
            if not valid:
                return JSONResponse({"error": err_msg}, status_code=400)
            if parsed is not None:
                temp_file.write(record_struct.pack(*parsed))

        status_code, result = await asyncio.to_thread(
            _db_execute_batch_import, _DB_PATH, temp_file
        )
        return JSONResponse(result, status_code=status_code)

    except ClientDisconnect:
        return JSONResponse(
            {"error": "client disconnected"},
            status_code=400,
            headers={"Connection": "close"},
        )
    except OSError:
        return JSONResponse(
            {"error": "connection error"},
            status_code=400,
            headers={"Connection": "close"},
        )
    except sqlite3.OperationalError:
        return JSONResponse(
            {"error": "database busy"},
            status_code=503,
            headers={"Connection": "close"},
        )
    finally:
        temp_file.close()


app = Starlette(
    routes=[
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
)


def main() -> None:
    global _DB_PATH
    parser = argparse.ArgumentParser(description="Multi-Account Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="TCP port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="Path to SQLite database")
    args = parser.parse_args()

    _DB_PATH = args.db
    init_db(_DB_PATH)

    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        backlog=SOCKET_BACKLOG,
        timeout_keep_alive=max(1, int(TRANSPORT_READ_DEADLINE)),
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
