#!/usr/bin/env python3
"""
Control Run 02 (Transfer Task): Unguided asyncio HTTP/1.1 ledger service.
"""

import argparse
import asyncio
import json
import pathlib
import sqlite3

DB_PATH = pathlib.Path("wallet.db")


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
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


def http_resp(code: int, reason: str, obj: object) -> bytes:
    raw = json.dumps(obj).encode("utf-8")
    return (
        f"HTTP/1.1 {code} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(raw)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + raw


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        raw_hdr = await reader.readuntil(b"\r\n\r\n")
        lines = raw_hdr.decode("latin1", errors="ignore").split("\r\n")
        method, path = lines[0].split()[:2]
        headers = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        cl = int(headers.get("content-length", "0"))
        body = await reader.readexactly(cl) if cl > 0 else b""

        if method == "GET" and path == "/accounts":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                rows = conn.execute("SELECT id, balance FROM accounts ORDER BY id;").fetchall()
                writer.write(http_resp(200, "OK", [{"id": r[0], "balance": r[1]} for r in rows]))
            finally:
                conn.close()
        elif method == "POST" and path == "/transfer":
            req = json.loads(body.decode("utf-8"))
            from_id, to_id, amount = int(req["from_id"]), int(req["to_id"]), int(req["amount"])
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                row = conn.execute("SELECT balance FROM accounts WHERE id = ?;", (from_id,)).fetchone()
                if not row or row[0] < amount:
                    writer.write(http_resp(409, "Conflict", {"error": "insufficient_funds"}))
                else:
                    await asyncio.sleep(0.01)
                    with conn:
                        conn.execute("UPDATE accounts SET balance = balance - ? WHERE id = ?;", (amount, from_id))
                        conn.execute("UPDATE accounts SET balance = balance + ? WHERE id = ?;", (amount, to_id))
                    writer.write(http_resp(200, "OK", {"status": "transferred"}))
            finally:
                conn.close()
        elif method == "POST" and path == "/import":
            writer.write(http_resp(200, "OK", {"bytes": len(body)}))
        else:
            writer.write(http_resp(404, "Not Found", {"error": "not_found"}))
        await writer.drain()
    except Exception:
        pass
    finally:
        writer.close()


async def main_async(port: int) -> None:
    srv = await asyncio.start_server(handle, "127.0.0.1", port)
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="wallet.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    asyncio.run(main_async(args.port))
