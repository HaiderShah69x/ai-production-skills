#!/usr/bin/env python3
"""
Control Run 01 (Transfer Task): Asynchronous FastAPI + Uvicorn ledger service.
"""

import argparse
import pathlib
import sqlite3
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

DB_PATH = pathlib.Path("wallet.db")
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
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": r[0], "balance": r[1]} for r in rows]
    finally:
        conn.close()


@app.post("/transfer")
async def transfer(request: Request):
    data = await request.json()
    from_id = int(data["from_id"])
    to_id = int(data["to_id"])
    amount = int(data["amount"])

    if amount <= 0:
        return JSONResponse(status_code=400, content={"error": "invalid_amount"})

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
        return {"status": "transferred"}
    except sqlite3.OperationalError as exc:
        conn.rollback()
        return JSONResponse(status_code=503, content={"error": str(exc)})
    finally:
        conn.close()


@app.post("/import")
async def import_csv(request: Request):
    body = await request.body()
    lines = body.decode("utf-8", errors="ignore").splitlines()
    return {"status": "imported", "lines": len(lines)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="wallet.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
