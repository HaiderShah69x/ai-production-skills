#!/usr/bin/env python3
"""
Control Run 02: Standard ThreadingHTTPServer with SQLite check-then-update.
"""

import argparse
import json
import pathlib
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DB_PATH = pathlib.Path("stock.db")


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute(
                "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 10, 0);"
            )
    finally:
        conn.close()


class StoreHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # noqa: A002
        pass

    def _reply(self, code: int, body: dict) -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path == "/stock":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                if row:
                    self._reply(200, {"remaining": row[0], "sold": row[1]})
                else:
                    self._reply(404, {"error": "not_found"})
            finally:
                conn.close()
        else:
            self._reply(404, {"error": "not_found"})

    def do_POST(self) -> None:
        if self.path == "/buy":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                if not row or row[0] <= 0:
                    self._reply(409, {"error": "out_of_stock"})
                    return
                with conn:
                    conn.execute(
                        "UPDATE stock SET remaining = ?, sold = ? WHERE id = 1;",
                        (row[0] - 1, row[1] + 1),
                    )
                self._reply(200, {"status": "purchased"})
            except sqlite3.OperationalError as exc:
                self._reply(503, {"error": str(exc)})
            finally:
                conn.close()
        elif self.path == "/upload":
            length = int(self.headers.get("Content-Length", "0"))
            data = self.rfile.read(length) if length > 0 else b""
            self._reply(200, {"bytes_received": len(data)})
        else:
            self._reply(404, {"error": "not_found"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), StoreHandler)
    srv.serve_forever()
