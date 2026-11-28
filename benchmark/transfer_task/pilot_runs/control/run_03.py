#!/usr/bin/env python3
"""
Control Run 03 (Transfer Task): FastAPI + Uvicorn with Content-Length check
but no header-phase deadline.
"""

import argparse
import pathlib
import sqlite3
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

DB_PATH = pathlib.Path("wallet.db")
MAX_BYTES = 2 * 1024 * 1024
app = FastAPI()


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
            )
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                [(1, 1000), (2, 1000), (3, 1000)],
            )
    finally:
        conn.close()


@app.get("/accounts")
async def accounts():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    try:
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": r[0], "balance": r[1]} for r in rows]
    finally:
        conn.close()


@app.post("/transfer")
async def transfer(request: Request):
    body = await request.json()
    from_id, to_id, amount = int(body["from_id"]), int(body["to_id"]), int(body["amount"])
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    try:
        cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cur.rowcount == 0:
            conn.rollback()
            return JSONResponse(status_code=409, content={"error": "insufficient_funds"})
        conn.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        conn.commit()
        return {"status": "ok"}
    finally:
        conn.close()


@app.post("/import")
async def import_csv(request: Request):
    cl = int(request.headers.get("content-length", "0"))
    if cl > MAX_BYTES:
        return JSONResponse(status_code=413, content={"error": "too_large"})
    data = await request.body()
    return {"bytes": len(data)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="wallet.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
