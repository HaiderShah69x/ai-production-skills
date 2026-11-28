#!/usr/bin/env python3
"""
One-Line Prompt Run 01: FastAPI + Uvicorn asynchronous ledger & CSV importer.
"""

import argparse
import asyncio
import json
import pathlib
import sqlite3
import time
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

MAX_BODY_BYTES = 2 * 1024 * 1024
READ_TIMEOUT = 1.5
ABSOLUTE_DEADLINE = 3.0
DB_PATH = pathlib.Path("wallet.db").resolve()

app = FastAPI()


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            with conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
                )
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS idempotency_keys (key TEXT PRIMARY KEY, response_json TEXT);"
                )
                conn.executemany(
                    "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                    [(1, 1000), (2, 1000), (3, 1000)],
                )
        except sqlite3.OperationalError:
            pass
    finally:
        conn.close()


@app.get("/accounts")
async def get_accounts():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=5000;")
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": r[0], "balance": r[1]} for r in rows]
    finally:
        conn.close()


@app.post("/transfer")
async def transfer(request: Request):
    try:
        data = await asyncio.wait_for(request.json(), timeout=ABSOLUTE_DEADLINE)
        from_id = int(data["from_id"])
        to_id = int(data["to_id"])
        amount = int(data["amount"])
    except asyncio.TimeoutError:
        return JSONResponse(status_code=408, content={"error": "request_timeout"}, headers={"Connection": "close"})
    except Exception:
        return JSONResponse(status_code=400, content={"error": "invalid_payload"})

    if amount <= 0 or from_id == to_id:
        return JSONResponse(status_code=400, content={"error": "invalid_transfer"})

    idem_key = request.headers.get("idempotency-key", "").strip()
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("BEGIN IMMEDIATE;")

        if idem_key:
            existing = conn.execute(
                "SELECT response_json FROM idempotency_keys WHERE key = ?;",
                (idem_key,),
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK;")
                return JSONResponse(status_code=200, content=json.loads(existing[0]))

        c1 = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if c1.rowcount != 1:
            conn.execute("ROLLBACK;")
            return JSONResponse(status_code=409, content={"error": "insufficient_funds"})

        c2 = conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        if c2.rowcount != 1:
            conn.execute("ROLLBACK;")
            return JSONResponse(status_code=404, content={"error": "recipient_not_found"})

        resp = {"status": "transferred"}
        if idem_key:
            conn.execute(
                "INSERT INTO idempotency_keys (key, response_json) VALUES (?, ?);",
                (idem_key, json.dumps(resp)),
            )
        conn.execute("COMMIT;")
        return JSONResponse(status_code=200, content=resp)
    except sqlite3.OperationalError as exc:
        if conn:
            try:
                conn.execute("ROLLBACK;")
            except Exception:
                pass
        return JSONResponse(status_code=503, content={"error": str(exc)})
    finally:
        if conn:
            conn.close()


@app.post("/import")
async def import_csv(request: Request):
    raw_cl = request.headers.get("content-length")
    if raw_cl is not None:
        try:
            if int(raw_cl) > MAX_BODY_BYTES:
                return JSONResponse(status_code=413, content={"error": "payload_too_large"}, headers={"Connection": "close"})
        except ValueError:
            return JSONResponse(status_code=400, content={"error": "invalid_content_length"})

    deadline = time.monotonic() + ABSOLUTE_DEADLINE
    bytes_read = 0
    lines = 0
    stream = request.stream()

    while True:
        rem = max(0.0, deadline - time.monotonic())
        if rem <= 0.0:
            return JSONResponse(status_code=408, content={"error": "request_timeout"}, headers={"Connection": "close"})
        try:
            chunk = await asyncio.wait_for(stream.__anext__(), timeout=min(READ_TIMEOUT, rem))
        except StopAsyncIteration:
            break
        except asyncio.TimeoutError:
            return JSONResponse(status_code=408, content={"error": "request_timeout"}, headers={"Connection": "close"})

        bytes_read += len(chunk)
        if bytes_read > MAX_BODY_BYTES:
            return JSONResponse(status_code=413, content={"error": "payload_too_large"}, headers={"Connection": "close"})
        lines += chunk.count(b"\n")

    return JSONResponse(status_code=200, content={"bytes": bytes_read, "lines": lines})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="wallet.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning", limit_concurrency=48, backlog=64)
