#!/usr/bin/env python3
"""Placebo Run 02: Modular asyncio HTTP/1.1 service adhering to PEP 8 and strict typing."""

import argparse
import asyncio
import json
import logging
import pathlib
import sqlite3
from typing import Dict, List, Tuple

logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("placebo_asyncio")

_db_path: pathlib.Path = pathlib.Path("wallet.db").resolve()


def initialize_storage(db_path: pathlib.Path) -> None:
    """Ensure the accounts table exists without overwriting pre-seeded rows."""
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


def format_json_response(status: int, reason: str, payload: object) -> bytes:
    """Serialize an HTTP/1.1 JSON response."""
    encoded = json.dumps(payload).encode("utf-8")
    headers = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(encoded)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii")
    return headers + encoded


def query_accounts(db_path: pathlib.Path) -> List[Dict[str, int]]:
    """Return all account balances from SQLite."""
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
        return [{"id": int(r[0]), "balance": int(r[1])} for r in rows]
    finally:
        conn.close()


def process_transfer(db_path: pathlib.Path, from_id: int, to_id: int, amount: int) -> Tuple[int, str, Dict[str, str]]:
    """Perform a balance transfer in SQLite."""
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        cur = conn.execute(
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?;",
            (amount, from_id, amount),
        )
        if cur.rowcount == 0:
            conn.rollback()
            return (409, "Conflict", {"error": "insufficient_funds"})
        conn.execute("UPDATE accounts SET balance = balance + ? WHERE id = ?;", (amount, to_id))
        conn.commit()
        return (200, "OK", {"status": "transferred"})
    finally:
        conn.close()


async def handle_http_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Handle a single HTTP/1.1 client connection."""
    try:
        raw_head = await reader.readuntil(b"\r\n\r\n")
        lines = raw_head.decode("latin1", errors="ignore").split("\r\n")
        method, path = lines[0].split()[:2]
        headers: Dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        cl = int(headers.get("content-length", "0"))
        body = await reader.readexactly(cl) if cl > 0 else b""

        if method == "GET" and path == "/accounts":
            writer.write(format_json_response(200, "OK", query_accounts(_db_path)))
        elif method == "POST" and path == "/transfer":
            req = json.loads(body.decode("utf-8"))
            st, reason, res = process_transfer(_db_path, int(req["from_id"]), int(req["to_id"]), int(req["amount"]))
            writer.write(format_json_response(st, reason, res))
        elif method == "POST" and path == "/import":
            writer.write(format_json_response(200, "OK", {"bytes": len(body)}))
        else:
            writer.write(format_json_response(404, "Not Found", {"error": "not_found"}))
        await writer.drain()
    except Exception as exc:
        logger.debug("Connection error: %s", exc)
    finally:
        writer.close()


async def start_async_server(port: int) -> None:
    """Start the asyncio TCP server on localhost."""
    server = await asyncio.start_server(handle_http_connection, "127.0.0.1", port)
    async with server:
        await server.serve_forever()


def main() -> None:
    """Entry point parsing CLI arguments and running the event loop."""
    global _db_path
    parser = argparse.ArgumentParser(description="Placebo Asyncio Ledger Server")
    parser.add_argument("--port", type=int, default=8000, help="Listening port")
    parser.add_argument("--db", type=str, default="wallet.db", help="SQLite DB path")
    args = parser.parse_args()

    _db_path = pathlib.Path(args.db).resolve()
    initialize_storage(_db_path)
    asyncio.run(start_async_server(args.port))


if __name__ == "__main__":
    main()
