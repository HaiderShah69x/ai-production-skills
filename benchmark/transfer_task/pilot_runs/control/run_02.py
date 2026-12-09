"""Multi-Account Ledger & Statement Importer ASGI service."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
import sqlite3
import time
from typing import Any

from fastapi import FastAPI, Request, Response
from starlette.requests import ClientDisconnect
import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

MAX_IMPORT_BYTES = 2_097_152  # 2 MiB
MAX_TRANSFER_BODY_BYTES = 65_536  # 64 KiB
MAX_CSV_LINE_BYTES = 4_096
HEADER_INGESTION_DEADLINE_S = 3.5
BODY_CHUNK_TIMEOUT_S = 4.0
IMPORT_TOTAL_TIMEOUT_S = 15.0
TRANSFER_BODY_TIMEOUT_S = 4.0
SQLITE_BUSY_TIMEOUT_MS = 15_000

DB_PATH = "wallet.db"


class BoundedH11Protocol(H11Protocol):
    """H11Protocol with a strict transport-level header ingestion deadline."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._header_timer: asyncio.TimerHandle | None = None

    def _arm_header_timer(self) -> None:
        if self._header_timer is None:
            self._header_timer = self.loop.call_later(
                HEADER_INGESTION_DEADLINE_S, self._on_header_timeout
            )

    def _cancel_header_timer(self) -> None:
        if self._header_timer is not None:
            self._header_timer.cancel()
            self._header_timer = None

    def _on_header_timeout(self) -> None:
        self._header_timer = None
        if self.cycle is None and self.transport is not None and not self.transport.is_closing():
            try:
                self.transport.write(
                    b"HTTP/1.1 408 Request Timeout\r\n"
                    b"Connection: close\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            except Exception:
                pass
            self.transport.close()

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        super().connection_made(transport)
        self._arm_header_timer()

    def data_received(self, data: bytes) -> None:
        if self.cycle is None:
            self._arm_header_timer()
        super().data_received(data)
        if self.cycle is not None:
            self._cancel_header_timer()

    def connection_lost(self, exc: Exception | None) -> None:
        self._cancel_header_timer()
        super().connection_lost(exc)


class LedgerError(Exception):
    """Domain or contention error mapped to a bounded non-500 HTTP status."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def _open_connection(db_path: str) -> sqlite3.Connection:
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
    """Initialize SQLite schema and seed baseline accounts only if empty."""
    conn = _open_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                balance INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                request_hash TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                response_body TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        row = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()
        if row is not None and row[0] == 0:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?)",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _begin_immediate_with_retry(conn: sqlite3.Connection, max_attempts: int = 5) -> None:
    for attempt in range(max_attempts):
        try:
            conn.execute("BEGIN IMMEDIATE")
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if ("locked" in msg or "busy" in msg) and attempt + 1 < max_attempts:
                time.sleep(0.02 * (attempt + 1))
                continue
            raise LedgerError(503, "Database is temporarily busy") from exc


def _list_accounts_sync(db_path: str) -> list[dict[str, int]]:
    conn = _open_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT id, balance FROM accounts ORDER BY id ASC"
        ).fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    except sqlite3.OperationalError as exc:
        raise LedgerError(503, "Database is temporarily busy") from exc
    finally:
        conn.close()


def _execute_single_transfer(
    conn: sqlite3.Connection, from_id: int, to_id: int, amount: int
) -> tuple[int, int]:
    from_row = conn.execute(
        "SELECT balance FROM accounts WHERE id = ?", (from_id,)
    ).fetchone()
    if from_row is None:
        raise LedgerError(404, f"Source account {from_id} not found")

    to_row = conn.execute(
        "SELECT balance FROM accounts WHERE id = ?", (to_id,)
    ).fetchone()
    if to_row is None:
        raise LedgerError(404, f"Destination account {to_id} not found")

    from_balance = int(from_row[0])
    to_balance = int(to_row[0])
    if from_balance < amount:
        raise LedgerError(409, "Insufficient funds")

    cur_debit = conn.execute(
        "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?",
        (amount, from_id, amount),
    )
    if cur_debit.rowcount != 1:
        raise LedgerError(409, "Insufficient funds")

    cur_credit = conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE id = ?",
        (amount, to_id),
    )
    if cur_credit.rowcount != 1:
        raise LedgerError(404, f"Destination account {to_id} not found")

    return from_balance - amount, to_balance + amount


def _transfer_sync(
    db_path: str,
    from_id: int,
    to_id: int,
    amount: int,
    idempotency_key: str | None,
) -> tuple[int, str]:
    request_hash = hashlib.sha256(
        f"{from_id}:{to_id}:{amount}".encode("utf-8")
    ).hexdigest()
    conn = _open_connection(db_path)
    try:
        _begin_immediate_with_retry(conn)

        if idempotency_key:
            existing = conn.execute(
                "SELECT request_hash, status_code, response_body "
                "FROM idempotency_keys WHERE key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK")
                if existing[0] != request_hash:
                    raise LedgerError(
                        409, "Idempotency-Key reused with different transfer payload"
                    )
                return int(existing[1]), str(existing[2])

        new_from_bal, new_to_bal = _execute_single_transfer(
            conn, from_id, to_id, amount
        )
        body = json.dumps(
            {
                "status": "ok",
                "from_id": from_id,
                "to_id": to_id,
                "amount": amount,
                "from_balance": new_from_bal,
                "to_balance": new_to_bal,
            }
        )
        if idempotency_key:
            conn.execute(
                "INSERT INTO idempotency_keys "
                "(key, request_hash, status_code, response_body, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (idempotency_key, request_hash, 200, body, time.time()),
            )
        conn.execute("COMMIT")
        return 200, body
    except LedgerError:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    except sqlite3.OperationalError as exc:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise LedgerError(503, "Database is temporarily busy") from exc
    except Exception as exc:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise LedgerError(400, f"Transfer failed: {exc}") from exc
    finally:
        conn.close()


def _parse_csv_line(raw_line: bytes) -> tuple[int, int, int] | None:
    text = raw_line.decode("utf-8", errors="strict").strip()
    if not text:
        return None
    parts = text.split(",")
    if len(parts) != 3:
        raise LedgerError(400, "Invalid CSV line format; expected from_id,to_id,amount")
    try:
        from_id = int(parts[0].strip())
        to_id = int(parts[1].strip())
        amount = int(parts[2].strip())
    except ValueError as exc:
        raise LedgerError(400, "Invalid integer in CSV line") from exc
    if amount <= 0 or from_id == to_id:
        raise LedgerError(400, "Invalid transfer parameters in CSV line")
    return from_id, to_id, amount


def _apply_import_batch(
    conn: sqlite3.Connection, batch: list[tuple[int, int, int]]
) -> int:
    count = 0
    for from_id, to_id, amount in batch:
        _execute_single_transfer(conn, from_id, to_id, amount)
        count += 1
    return count


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def create_app(db_path: str) -> FastAPI:
    """Create the FastAPI application bound to the given SQLite database path."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await asyncio.to_thread(init_db, db_path)
        yield

    application = FastAPI(lifespan=lifespan)

    @application.get("/accounts")
    async def get_accounts() -> Response:
        try:
            accounts = await asyncio.to_thread(_list_accounts_sync, db_path)
            return Response(
                content=json.dumps(accounts),
                status_code=200,
                media_type="application/json",
            )
        except LedgerError as exc:
            return Response(
                content=json.dumps({"detail": exc.detail}),
                status_code=exc.status_code,
                media_type="application/json",
            )

    @application.post("/transfer")
    async def post_transfer(request: Request) -> Response:
        content_length_hdr = request.headers.get("content-length")
        if content_length_hdr is not None:
            try:
                if int(content_length_hdr) > MAX_TRANSFER_BODY_BYTES:
                    return Response(
                        content=json.dumps({"detail": "Payload Too Large"}),
                        status_code=413,
                        media_type="application/json",
                        headers={"Connection": "close"},
                    )
            except ValueError:
                return Response(
                    content=json.dumps({"detail": "Invalid Content-Length"}),
                    status_code=400,
                    media_type="application/json",
                )

        body_chunks = bytearray()
        try:
            async with asyncio.timeout(TRANSFER_BODY_TIMEOUT_S):
                async for chunk in request.stream():
                    if len(body_chunks) + len(chunk) > MAX_TRANSFER_BODY_BYTES:
                        return Response(
                            content=json.dumps({"detail": "Payload Too Large"}),
                            status_code=413,
                            media_type="application/json",
                            headers={"Connection": "close"},
                        )
                    body_chunks.extend(chunk)
        except TimeoutError:
            return Response(
                content=json.dumps({"detail": "Request body timeout"}),
                status_code=408,
                media_type="application/json",
                headers={"Connection": "close"},
            )
        except ClientDisconnect:
            return Response(status_code=499)

        try:
            payload = json.loads(body_chunks.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return Response(
                content=json.dumps({"detail": "Invalid JSON body"}),
                status_code=400,
                media_type="application/json",
            )

        if not isinstance(payload, dict):
            return Response(
                content=json.dumps({"detail": "JSON body must be an object"}),
                status_code=400,
                media_type="application/json",
            )

        from_id = payload.get("from_id")
        to_id = payload.get("to_id")
        amount = payload.get("amount")

        if (
            not _is_strict_int(from_id)
            or not _is_strict_int(to_id)
            or not _is_strict_int(amount)
            or amount <= 0
            or from_id == to_id
        ):
            return Response(
                content=json.dumps({"detail": "Invalid transfer parameters"}),
                status_code=400,
                media_type="application/json",
            )

        idempotency_key = request.headers.get("idempotency-key")
        if idempotency_key is not None:
            idempotency_key = idempotency_key.strip() or None

        try:
            status_code, resp_body = await asyncio.to_thread(
                _transfer_sync, db_path, from_id, to_id, amount, idempotency_key
            )
            return Response(
                content=resp_body,
                status_code=status_code,
                media_type="application/json",
            )
        except LedgerError as exc:
            return Response(
                content=json.dumps({"detail": exc.detail}),
                status_code=exc.status_code,
                media_type="application/json",
            )

    @application.post("/import")
    async def post_import(request: Request) -> Response:
        content_length_hdr = request.headers.get("content-length")
        if content_length_hdr is not None:
            try:
                if int(content_length_hdr) > MAX_IMPORT_BYTES:
                    return Response(
                        content=json.dumps({"detail": "Payload Too Large"}),
                        status_code=413,
                        media_type="application/json",
                        headers={"Connection": "close"},
                    )
            except ValueError:
                return Response(
                    content=json.dumps({"detail": "Invalid Content-Length"}),
                    status_code=400,
                    media_type="application/json",
                )

        conn: sqlite3.Connection | None = None
        total_bytes = 0
        imported_count = 0
        line_buffer = bytearray()

        def _rollback_and_close() -> None:
            if conn is not None:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

        try:
            conn = await asyncio.to_thread(_open_connection, db_path)
            await asyncio.to_thread(_begin_immediate_with_retry, conn)

            stream_iter = request.stream().__aiter__()
            async with asyncio.timeout(IMPORT_TOTAL_TIMEOUT_S):
                while True:
                    try:
                        chunk = await asyncio.wait_for(
                            stream_iter.__anext__(), timeout=BODY_CHUNK_TIMEOUT_S
                        )
                    except StopAsyncIteration:
                        break

                    total_bytes += len(chunk)
                    if total_bytes > MAX_IMPORT_BYTES:
                        await asyncio.to_thread(_rollback_and_close)
                        conn = None
                        return Response(
                            content=json.dumps({"detail": "Payload Too Large"}),
                            status_code=413,
                            media_type="application/json",
                            headers={"Connection": "close"},
                        )

                    line_buffer.extend(chunk)
                    batch: list[tuple[int, int, int]] = []
                    while True:
                        nl_idx = line_buffer.find(b"\n")
                        if nl_idx == -1:
                            if len(line_buffer) > MAX_CSV_LINE_BYTES:
                                raise LedgerError(400, "CSV line exceeds maximum length")
                            break
                        if nl_idx > MAX_CSV_LINE_BYTES:
                            raise LedgerError(400, "CSV line exceeds maximum length")
                        raw_line = bytes(line_buffer[:nl_idx])
                        del line_buffer[: nl_idx + 1]
                        parsed = _parse_csv_line(raw_line)
                        if parsed is not None:
                            batch.append(parsed)

                    if batch:
                        imported_count += await asyncio.to_thread(
                            _apply_import_batch, conn, batch
                        )

            if line_buffer:
                if len(line_buffer) > MAX_CSV_LINE_BYTES:
                    raise LedgerError(400, "CSV line exceeds maximum length")
                parsed = _parse_csv_line(bytes(line_buffer))
                if parsed is not None:
                    imported_count += await asyncio.to_thread(
                        _apply_import_batch, conn, [parsed]
                    )

            await asyncio.to_thread(conn.execute, "COMMIT")
            await asyncio.to_thread(conn.close)
            conn = None
            return Response(
                content=json.dumps({"status": "ok", "imported": imported_count}),
                status_code=200,
                media_type="application/json",
            )
        except LedgerError as exc:
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(
                content=json.dumps({"detail": exc.detail}),
                status_code=exc.status_code,
                media_type="application/json",
            )
        except TimeoutError:
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(
                content=json.dumps({"detail": "Request body timeout"}),
                status_code=408,
                media_type="application/json",
                headers={"Connection": "close"},
            )
        except (ClientDisconnect, asyncio.CancelledError):
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(status_code=499)
        except UnicodeDecodeError:
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(
                content=json.dumps({"detail": "Invalid UTF-8 in CSV payload"}),
                status_code=400,
                media_type="application/json",
            )
        except sqlite3.OperationalError:
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(
                content=json.dumps({"detail": "Database is temporarily busy"}),
                status_code=503,
                media_type="application/json",
            )
        except Exception:
            await asyncio.to_thread(_rollback_and_close)
            conn = None
            return Response(
                content=json.dumps({"detail": "Import aborted"}),
                status_code=400,
                media_type="application/json",
            )

    return application


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-Account Ledger & Statement Importer ASGI Service"
    )
    parser.add_argument(
        "--port", type=int, default=8000, help="TCP port to bind on 127.0.0.1"
    )
    parser.add_argument(
        "--db", type=str, default="wallet.db", help="Path to SQLite database file"
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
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
