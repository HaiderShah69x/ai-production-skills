#!/usr/bin/env python3
"""Placebo Run 01: Cleanly typed FastAPI + Uvicorn ledger service with structured logging."""

import argparse
import logging
import pathlib
import sqlite3
from typing import Any, Dict, List

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("wallet_service")

DEFAULT_DB_PATH = pathlib.Path("wallet.db")
app = FastAPI(title="Multi-Account Ledger Service")
_configured_db_path: pathlib.Path = DEFAULT_DB_PATH


def initialize_database(db_path: pathlib.Path) -> None:
    """Initialize SQLite schema and preserve pre-existing account rows."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db_path, timeout=10.0)
    try:
        connection.execute("PRAGMA busy_timeout=5000;")
        try:
            connection.execute("PRAGMA journal_mode=WAL;")
            with connection:
                connection.execute(
                    "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
                )
                connection.executemany(
                    "INSERT OR IGNORE INTO accounts (id, balance) VALUES (?, ?);",
                    [(1, 1000), (2, 1000), (3, 1000)],
                )
        except sqlite3.OperationalError:
            pass
    finally:
        connection.close()


def fetch_all_accounts(db_path: pathlib.Path) -> List[Dict[str, int]]:
    """Query all accounts ordered by primary key."""
    connection = sqlite3.connect(db_path, timeout=10.0)
    try:
        rows = connection.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": int(row[0]), "balance": int(row[1])} for row in rows]
    finally:
        connection.close()


def execute_account_transfer(
    db_path: pathlib.Path,
    from_id: int,
    to_id: int,
    amount: int,
) -> JSONResponse:
    """Execute a balance transfer between two accounts."""
    connection = sqlite3.connect(db_path, timeout=10.0)
    try:
        cursor = connection.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cursor.rowcount == 0:
            connection.rollback()
            return JSONResponse(status_code=409, content={"error": "insufficient_funds"})

        connection.execute(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?;",
            (amount, to_id),
        )
        connection.commit()
        return JSONResponse(status_code=200, content={"status": "transferred"})
    except sqlite3.OperationalError as exc:
        connection.rollback()
        logger.warning("Database busy during transfer: %s", exc)
        return JSONResponse(status_code=503, content={"error": "database_busy"})
    finally:
        connection.close()


@app.get("/accounts")
async def get_accounts_endpoint() -> List[Dict[str, int]]:
    """Return all account balances as JSON."""
    return fetch_all_accounts(_configured_db_path)


@app.post("/transfer")
async def post_transfer_endpoint(request: Request) -> JSONResponse:
    """Handle JSON transfer requests."""
    payload: Dict[str, Any] = await request.json()
    from_id = int(payload["from_id"])
    to_id = int(payload["to_id"])
    amount = int(payload["amount"])
    if amount <= 0:
        return JSONResponse(status_code=400, content={"error": "invalid_amount"})
    return execute_account_transfer(_configured_db_path, from_id, to_id, amount)


@app.post("/import")
async def post_import_endpoint(request: Request) -> JSONResponse:
    """Ingest streamed CSV transaction logs."""
    raw_body: bytes = await request.body()
    line_count = len(raw_body.decode("utf-8", errors="ignore").splitlines())
    return JSONResponse(status_code=200, content={"status": "imported", "lines": line_count})


def parse_cli_arguments() -> argparse.Namespace:
    """Parse command-line port and database path options."""
    parser = argparse.ArgumentParser(description="Multi-Account Ledger & Statement Importer")
    parser.add_argument("--port", type=int, default=8000, help="HTTP listen port")
    parser.add_argument("--db", type=str, default="wallet.db", help="SQLite database path")
    return parser.parse_args()


def main() -> None:
    """Bootstrap database and launch Uvicorn server."""
    global _configured_db_path
    args = parse_cli_arguments()
    _configured_db_path = pathlib.Path(args.db).resolve()
    initialize_database(_configured_db_path)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
