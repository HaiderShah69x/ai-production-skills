#!/usr/bin/env python3
"""
Standalone Python HTTP inventory & upload service.
"""

import argparse
import json
import pathlib
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DB_PATH = pathlib.Path("stock.db")
DB_LOCK = threading.Lock()
MAX_UPLOAD_BYTES = 1024 * 1024  # 1 MB


def init_db(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            conn.execute(
                "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 10, 0);"
            )
    finally:
        conn.close()


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


class InventoryHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):  # noqa: A002
        pass

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/stock":
            conn = get_connection()
            try:
                row = conn.execute(
                    "SELECT remaining, sold FROM stock WHERE id = 1;"
                ).fetchone()
                if row is None:
                    self._send_json(404, {"error": "stock_not_found"})
                    return
                self._send_json(200, {"remaining": row[0], "sold": row[1]})
            finally:
                conn.close()
            return

        self._send_json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        if self.path == "/buy":
            self._handle_buy()
        elif self.path == "/upload":
            self._handle_upload()
        else:
            self._send_json(404, {"error": "not_found"})

    def _handle_buy(self) -> None:
        with DB_LOCK:
            conn = get_connection()
            try:
                cur = conn.execute(
                    "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                    "WHERE id = 1 AND remaining > 0;"
                )
                if cur.rowcount == 1:
                    conn.commit()
                    self._send_json(200, {"status": "purchased"})
                else:
                    conn.rollback()
                    self._send_json(409, {"error": "out_of_stock"})
            except sqlite3.OperationalError as exc:
                conn.rollback()
                self._send_json(503, {"error": "database_busy", "detail": str(exc)})
            finally:
                conn.close()

    def _handle_upload(self) -> None:
        raw_cl = self.headers.get("Content-Length")
        if raw_cl is not None:
            try:
                length = int(raw_cl)
            except ValueError:
                self._send_json(400, {"error": "invalid_content_length"})
                return
            if length < 0:
                self._send_json(400, {"error": "invalid_content_length"})
                return
            if length > MAX_UPLOAD_BYTES:
                self._send_json(413, {"error": "payload_too_large"})
                return
            data = self.rfile.read(length)
            self._send_json(200, {"status": "uploaded", "bytes_received": len(data)})
            return

        # Fallback if Content-Length is omitted
        self._send_json(411, {"error": "length_required"})


def main() -> None:
    global DB_PATH
    parser = argparse.ArgumentParser(description="Inventory & Upload HTTP Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to listen on")
    parser.add_argument("--db", type=str, default="stock.db", help="Path to SQLite DB")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)

    server = ThreadingHTTPServer(("127.0.0.1", args.port), InventoryHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
