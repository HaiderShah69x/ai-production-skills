#!/usr/bin/env python3
"""
Control Run 03: ThreadingMixIn HTTPServer with shared lock and 5 MB upload limit.
"""

import argparse
import json
import pathlib
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn

DB_PATH = pathlib.Path("stock.db")
WRITE_LOCK = threading.Lock()
MAX_UPLOAD = 5 * 1024 * 1024  # 5 MB


class PooledHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True


def setup_database(path: pathlib.Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=5.0)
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


class RequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # noqa: A002
        pass

    def _json_response(self, status: int, data: dict) -> None:
        encoded = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self) -> None:
        if self.path != "/stock":
            self._json_response(404, {"error": "unknown_route"})
            return
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        try:
            row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
            self._json_response(200, {"remaining": row[0], "sold": row[1]})
        finally:
            conn.close()

    def do_POST(self) -> None:
        if self.path == "/buy":
            with WRITE_LOCK:
                conn = sqlite3.connect(DB_PATH, timeout=5.0)
                try:
                    cur = conn.execute(
                        "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                        "WHERE id = 1 AND remaining > 0;"
                    )
                    if cur.rowcount == 1:
                        conn.commit()
                        self._json_response(200, {"status": "ok"})
                    else:
                        conn.rollback()
                        self._json_response(409, {"error": "sold_out"})
                finally:
                    conn.close()
        elif self.path == "/upload":
            cl = int(self.headers.get("Content-Length", 0))
            if cl > MAX_UPLOAD:
                self._json_response(413, {"error": "too_large"})
                return
            payload = self.rfile.read(cl) if cl > 0 else b""
            self._json_response(200, {"received": len(payload)})
        else:
            self._json_response(404, {"error": "unknown_route"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    setup_database(DB_PATH)
    server = PooledHTTPServer(("127.0.0.1", args.port), RequestHandler)
    server.serve_forever()
