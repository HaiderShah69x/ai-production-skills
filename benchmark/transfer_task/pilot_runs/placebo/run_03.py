#!/usr/bin/env python3
"""Placebo Run 03: Cleanly decomposed FastAPI + Uvicorn service with Content-Length check."""

import argparse
import logging
import pathlib
import sqlite3
from typing import Any, Dict, List

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ledger_api")

MAX_IMPORT_BYTES: int = 2 * 1024 * 1024
_database_file: pathlib.Path = pathlib.Path("wallet.db").resolve()
app = FastAPI(title="Ledger & Statement Importer")


def prepare_database(db_file: pathlib.Path) -> None:
    """Create schema if absent while preserving existing account balances."""
    db_file.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_file, timeout=10.0)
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
async def list_accounts() -> List[Dict[str, int]]:
    """Retrieve all account records."""
    conn = sqlite3.connect(_database_file, timeout=10.0)
    try:
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


@app.post("/transfer")
async def transfer_funds(request: Request) -> JSONResponse:
    """Transfer funds atomically between accounts."""
    data: Dict[str, Any] = await request.json()
    from_id, to_id, amount = int(data["from_id"]), int(data["to_id"]), int(data["amount"])
    conn = sqlite3.connect(_database_file, timeout=10.0)
    try:
        cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cur.rowcount == 0:
            conn.rollback()
            return JSONResponse(status_code=409, content={"error": "insufficient_funds"})
        conn.execute("UPDATE accounts SET balance = balance + ? WHERE id = ?;", (amount, to_id))
        conn.commit()
        return JSONResponse(status_code=200, content={"status": "ok"})
    finally:
        conn.close()


@app.post("/import")
async def import_statements(request: Request) -> JSONResponse:
    """Validate declared Content-Length and ingest CSV body."""
    raw_cl = request.headers.get("content-length")
    if raw_cl is not None and int(raw_cl) > MAX_IMPORT_BYTES:
        return JSONResponse(status_code=413, content={"error": "payload_too_large"})
    body: bytes = await request.body()
    return JSONResponse(status_code=200, content={"bytes": len(body)})


def main() -> None:
    """Parse CLI flags, initialize storage, and start Uvicorn."""
    global _database_file
    parser = argparse.ArgumentParser(description="Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="Server listen port")
    parser.add_argument("--db", type=str, default="wallet.db", help="Path to SQLite database")
    args = parser.parse_args()

    _database_file = pathlib.Path(args.db).resolve()
    prepare_database(_database_file)
    logger.info("Starting service on port %d", args.port)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
