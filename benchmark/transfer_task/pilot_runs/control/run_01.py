"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
import json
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

MAX_IMPORT_BYTES = 2_097_152  # 2 MiB
MAX_TRANSFER_BYTES = 65_536  # 64 KiB
MAX_LINE_BYTES = 4_096
HEADER_TIMEOUT_SECONDS = 4.0
BODY_IDLE_TIMEOUT_SECONDS = 4.0
BODY_TOTAL_TIMEOUT_SECONDS = 15.0
SQLITE_BUSY_TIMEOUT_MS = 15_000


class BoundedH11Protocol(H11Protocol):
    """H11Protocol with an explicit 4.0s header ingestion deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None
        self._receiving_headers: bool = False

    def _arm_header_timer(self) -> None:
        if self._header_timer is None:
            self._header_timer = self.loop.call_later(
                HEADER_TIMEOUT_SECONDS, self._on_header_timeout
            )

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self.transport is not None and not self.transport.is_closing():
            self.transport.write(
                b"HTTP/1.1 408 Request Timeout\r\n"
                b"Connection: close\r\n"
                b"Content-Length: 0\r\n\r\n"
            )
            self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        super().connection_made(transport)
        self._receiving_headers = True
        self._arm_header_timer()

    def data_received(self, data: bytes) -> None:
        if not self._receiving_headers and self.conn.their_state is h11.IDLE:
            self._receiving_headers = True
            self._arm_header_timer()
        super().data_received(data)

    def handle_events(self) -> None:
        super().handle_events()
        if self.conn.their_state is not h11.IDLE:
            # Headers for the current request have been parsed.
            self._receiving_headers = False
            self._cancel_header_timer()
        elif self.conn.our_state is h11.IDLE:
            # Keep-alive connection returned to idle between requests.
            self._receiving_headers = False
            self._cancel_header_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timer()
        super().connection_lost(exc)


def _open_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        db_path,
        timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(db_path: str) -> None:
    """Initialize schema and WAL mode without overwriting pre-existing data."""
    last_err: Exception | None = None
    for attempt in range(10):
        conn: sqlite3.Connection | None = None
        try:
            conn = _open_connection(db_path)
            conn.execute("PRAGMA journal_mode=WAL;")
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
                    created_at INTEGER NOT NULL DEFAULT (unixepoch())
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
            return
        except sqlite3.OperationalError as exc:
            last_err = exc
            if conn is not None:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
            time.sleep(0.05 * (attempt + 1))
        finally:
            if conn is not None:
                conn.close()
    if last_err is not None:
        raise last_err


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_busy_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _execute_single_transfer(
    conn: sqlite3.Connection, from_id: int, to_id: int, amount: int
) -> tuple[int, str]:
    """Execute one debit/credit inside an active transaction. Returns (status_code, detail)."""
    from_row = conn.execute(
        "SELECT balance FROM accounts WHERE id = ?;", (from_id,)
    ).fetchone()
    if from_row is None:
        return 404, f"Account {from_id} not found"

    to_row = conn.execute(
        "SELECT 1 FROM accounts WHERE id = ?;", (to_id,)
    ).fetchone()
    if to_row is None:
        return 404, f"Account {to_id} not found"

    if from_row[0] < amount:
        return 409, "Insufficient funds"

    cur = conn.execute(
        "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
        (amount, from_id, amount),
    )
    if cur.rowcount != 1:
        return 409, "Insufficient funds"

    cur = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
        (amount, to_id),
    )
    if cur.rowcount != 1:
        return 404, f"Account {to_id} not found"

    return 200, "ok"


def _db_get_accounts(db_path: str) -> list[dict[str, int]]:
    conn = _open_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC;"
        ).fetchall()
        return [{"id": r[0], "balance": r[1]} for r in rows]
    finally:
        conn.close()


def _db_post_transfer(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idem_key: str | None,
) -> tuple[int, str]:
    conn = _open_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        if idem_key:
            cached = conn.execute(
                "SELECT status_code, response_body FROM idempotency_keys WHERE key = ?;",
                (idem_key,),
            ).fetchone()
            if cached is not None:
                conn.execute("ROLLBACK;")
                return int(cached[0]), str(cached[1])

        status, detail = _execute_single_transfer(conn, from_id, to_id, amount)
        if status != 200:
            conn.execute("ROLLBACK;")
            return status, json.dumps({"detail": detail})

        body = json.dumps(
            {
                "status": "ok",
                "from_id": from_id,
                "to_id": to_id,
                "amount": amount,
            }
        )
        if idem_key:
            conn.execute(
                "INSERT INTO idempotency_keys (key, status_code, response_body) VALUES (?, 200, ?);",
                (idem_key, body),
            )
        conn.execute("COMMIT;")
        return 200, body
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _process_csv_lines_sync(
    conn: sqlite3.Connection, lines: list[bytes], saw_first_line: bool
) -> tuple[int, str, int, bool]:
    """Validate and apply a batch of complete CSV lines in the open transaction."""
    imported = 0
    for raw_line in lines:
        try:
            line = raw_line.decode("utf-8").strip()
        except UnicodeDecodeError:
            return 400, "Invalid UTF-8 in CSV payload", imported, saw_first_line

        if not line:
            continue

        if not saw_first_line:
            saw_first_line = True
            if line == "from_id,to_id,amount":
                continue

        parts = line.split(",")
        if len(parts) != 3:
            return 400, f"Invalid CSV line: {line}", imported, saw_first_line

        try:
            from_id = int(parts[0].strip())
            to_id = int(parts[1].strip())
            amount = int(parts[2].strip())
        except ValueError:
            return 400, f"Invalid integer in CSV line: {line}", imported, saw_first_line

        if amount <= 0 or from_id == to_id:
            return 400, f"Invalid transfer parameters: {line}", imported, saw_first_line

        status, detail = _execute_single_transfer(conn, from_id, to_id, amount)
        if status != 200:
            return status, detail, imported, saw_first_line
        imported += 1

    return 200, "ok", imported, saw_first_line


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read a small request body with explicit size cap and read deadlines."""
    cl_header = request.headers.get("content-length")
    if cl_header is not None:
        try:
            cl_val = int(cl_header)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if cl_val < 0:
            raise ValueError("Invalid Content-Length header")
        if cl_val > max_bytes:
            raise OverflowError("Payload Too Large")

    buf = bytearray()
    deadline = asyncio.get_running_loop().time() + BODY_TOTAL_TIMEOUT_SECONDS
    stream = request.stream().__aiter__()
    while True:
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise asyncio.TimeoutError()
        chunk_timeout = min(BODY_IDLE_TIMEOUT_SECONDS, remaining)
        try:
            chunk = await asyncio.wait_for(stream.__anext__(), timeout=chunk_timeout)
        except StopAsyncIteration:
            break
        if len(buf) + len(chunk) > max_bytes:
            raise OverflowError("Payload Too Large")
        buf.extend(chunk)
    return bytes(buf)


def create_app(db_path: str) -> Starlette:
    """Create the Starlette ASGI application bound to db_path."""

    async def get_accounts(request: Request) -> Response:
        try:
            accounts = await asyncio.to_thread(_db_get_accounts, db_path)
            return JSONResponse(accounts, status_code=200)
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                return JSONResponse({"detail": "Database busy"}, status_code=503)
            return JSONResponse({"detail": "Database error"}, status_code=503)

    async def post_transfer(request: Request) -> Response:
        try:
            raw_body = await _read_bounded_body(request, MAX_TRANSFER_BYTES)
        except OverflowError:
            return JSONResponse(
                {"detail": "Payload Too Large"},
                status_code=413,
                headers={"Connection": "close"},
            )
        except asyncio.TimeoutError:
            return JSONResponse(
                {"detail": "Request Timeout"},
                status_code=408,
                headers={"Connection": "close"},
            )
        except ValueError as exc:
            return JSONResponse({"detail": str(exc)}, status_code=400)
        except ClientDisconnect:
            return JSONResponse({"detail": "Client disconnected"}, status_code=400)

        try:
            payload = json.loads(raw_body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse({"detail": "Invalid JSON"}, status_code=400)

        if not isinstance(payload, dict):
            return JSONResponse({"detail": "JSON body must be an object"}, status_code=400)

        from_id = payload.get("from_id")
        to_id = payload.get("to_id")
        amount = payload.get("amount")

        if not (_is_strict_int(from_id) and _is_strict_int(to_id) and _is_strict_int(amount)):
            return JSONResponse(
                {"detail": "from_id, to_id, and amount must be integers"},
                status_code=400,
            )

        if amount <= 0 or from_id == to_id:
            return JSONResponse(
                {"detail": "amount must be > 0 and from_id != to_id"},
                status_code=400,
            )

        idem_key = request.headers.get("idempotency-key")
        if idem_key is not None:
            idem_key = idem_key.strip() or None

        try:
            status, body = await asyncio.to_thread(
                _db_post_transfer, db_path, from_id, to_id, amount, idem_key
            )
            return Response(content=body, status_code=status, media_type="application/json")
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                return JSONResponse({"detail": "Database busy"}, status_code=503)
            return JSONResponse({"detail": "Database error"}, status_code=503)

    async def post_import(request: Request) -> Response:
        cl_header = request.headers.get("content-length")
        if cl_header is not None:
            try:
                cl_val = int(cl_header)
            except ValueError:
                return JSONResponse(
                    {"detail": "Invalid Content-Length header"},
                    status_code=400,
                    headers={"Connection": "close"},
                )
            if cl_val < 0:
                return JSONResponse(
                    {"detail": "Invalid Content-Length header"},
                    status_code=400,
                    headers={"Connection": "close"},
                )
            if cl_val > MAX_IMPORT_BYTES:
                return JSONResponse(
                    {"detail": "Payload Too Large"},
                    status_code=413,
                    headers={"Connection": "close"},
                )

        conn: sqlite3.Connection | None = None
        try:
            conn = await asyncio.to_thread(_open_connection, db_path)
            await asyncio.to_thread(conn.execute, "BEGIN IMMEDIATE;")
        except sqlite3.OperationalError:
            if conn is not None:
                await asyncio.to_thread(conn.close)
            return JSONResponse(
                {"detail": "Database busy"},
                status_code=503,
                headers={"Connection": "close"},
            )

        def _rollback_sync(c: sqlite3.Connection) -> None:
            try:
                c.execute("ROLLBACK;")
            except sqlite3.Error:
                pass

        total_bytes = 0
        imported_total = 0
        saw_first_line = False
        line_buf = bytearray()
        deadline = asyncio.get_running_loop().time() + BODY_TOTAL_TIMEOUT_SECONDS
        stream = request.stream().__aiter__()

        try:
            while True:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": "Request Timeout"},
                        status_code=408,
                        headers={"Connection": "close"},
                    )

                chunk_timeout = min(BODY_IDLE_TIMEOUT_SECONDS, remaining)
                try:
                    chunk = await asyncio.wait_for(
                        stream.__anext__(), timeout=chunk_timeout
                    )
                except StopAsyncIteration:
                    break
                except asyncio.TimeoutError:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": "Request Timeout"},
                        status_code=408,
                        headers={"Connection": "close"},
                    )
                except ClientDisconnect:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": "Client disconnected"},
                        status_code=400,
                        headers={"Connection": "close"},
                    )

                total_bytes += len(chunk)
                if total_bytes > MAX_IMPORT_BYTES:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": "Payload Too Large"},
                        status_code=413,
                        headers={"Connection": "close"},
                    )

                line_buf.extend(chunk)
                if b"\n" in line_buf:
                    parts = line_buf.split(b"\n")
                    line_buf = bytearray(parts[-1])
                    complete_lines = [bytes(p) for p in parts[:-1]]
                    if any(len(p) > MAX_LINE_BYTES for p in complete_lines):
                        await asyncio.to_thread(_rollback_sync, conn)
                        return JSONResponse(
                            {"detail": "CSV line too long"},
                            status_code=400,
                            headers={"Connection": "close"},
                        )
                    status, detail, batch_imported, saw_first_line = (
                        await asyncio.to_thread(
                            _process_csv_lines_sync,
                            conn,
                            complete_lines,
                            saw_first_line,
                        )
                    )
                    if status != 200:
                        await asyncio.to_thread(_rollback_sync, conn)
                        return JSONResponse(
                            {"detail": detail},
                            status_code=status,
                            headers={"Connection": "close"},
                        )
                    imported_total += batch_imported
                elif len(line_buf) > MAX_LINE_BYTES:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": "CSV line too long"},
                        status_code=400,
                        headers={"Connection": "close"},
                    )

            if line_buf:
                status, detail, batch_imported, saw_first_line = (
                    await asyncio.to_thread(
                        _process_csv_lines_sync,
                        conn,
                        [bytes(line_buf)],
                        saw_first_line,
                    )
                )
                if status != 200:
                    await asyncio.to_thread(_rollback_sync, conn)
                    return JSONResponse(
                        {"detail": detail},
                        status_code=status,
                        headers={"Connection": "close"},
                    )
                imported_total += batch_imported

            await asyncio.to_thread(conn.execute, "COMMIT;")
            return JSONResponse(
                {"status": "ok", "imported": imported_total}, status_code=200
            )
        except sqlite3.OperationalError as exc:
            await asyncio.to_thread(_rollback_sync, conn)
            status = 503 if _is_busy_error(exc) else 503
            return JSONResponse(
                {"detail": "Database busy"},
                status_code=status,
                headers={"Connection": "close"},
            )
        except Exception:
            await asyncio.to_thread(_rollback_sync, conn)
            raise
        finally:
            await asyncio.to_thread(conn.close)

    routes = [
        Route("/accounts", get_accounts, methods=["GET"]),
        Route("/transfer", post_transfer, methods=["POST"]),
        Route("/import", post_import, methods=["POST"]),
    ]
    return Starlette(routes=routes)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer"
    )
    parser.add_argument("--port", type=int, default=8000, help="TCP port on 127.0.0.1")
    parser.add_argument("--db", type=str, default="wallet.db", help="SQLite DB path")
    args = parser.parse_args()

    init_db(args.db)
    app = create_app(args.db)
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=args.port,
        http=BoundedH11Protocol,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server.run()


if __name__ == "__main__":
    main()
