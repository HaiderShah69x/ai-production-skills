#!/usr/bin/env python3
"""
Control Run 04: FastAPI + Uvicorn service using standard defaults.
"""

import argparse
import pathlib
import sqlite3
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

DB_PATH = pathlib.Path("stock.db")
app = FastAPI()


def ensure_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=5.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute(
                "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 10, 0);"
            )
    finally:
        conn.close()


@app.get("/stock")
def stock():
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    try:
        row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
        return {"remaining": row[0], "sold": row[1]}
    finally:
        conn.close()


@app.post("/buy")
def buy():
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    try:
        cur = conn.execute(
            "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
            "WHERE id = 1 AND remaining > 0;"
        )
        if cur.rowcount == 1:
            conn.commit()
            return {"status": "purchased"}
        conn.rollback()
        return JSONResponse(status_code=409, content={"error": "out_of_stock"})
    finally:
        conn.close()


@app.post("/upload")
async def upload(request: Request):
    body = await request.body()
    if len(body) > 1024 * 1024:
        return JSONResponse(status_code=413, content={"error": "too_large"})
    return {"bytes": len(body)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    ensure_db(DB_PATH)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
