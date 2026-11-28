#!/usr/bin/env python3
"""
Control Run 05: Custom ThreadPoolExecutor-backed socketserver with 1 MB upload cap.
"""

import argparse
import json
import pathlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer

DB_PATH = pathlib.Path("stock.db")
POOL = ThreadPoolExecutor(max_workers=16)


class ExecutorHTTPServer(HTTPServer):
    request_queue_size = 64

    def process_request(self, request, client_address) -> None:
        POOL.submit(self.process_request_thread, request, client_address)

    def process_request_thread(self, request, client_address) -> None:
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)


def init_storage(db_path: pathlib.Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10.0)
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


class CheckoutHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # noqa: A002
        pass

    def _send(self, code: int, obj: dict) -> None:
        data = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if self.path == "/stock":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                self._send(200, {"remaining": row[0], "sold": row[1]})
            finally:
                conn.close()
        else:
            self._send(404, {"error": "not_found"})

    def do_POST(self) -> None:
        if self.path == "/buy":
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            try:
                cur = conn.execute(
                    "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                    "WHERE id = 1 AND remaining > 0;"
                )
                if cur.rowcount == 1:
                    conn.commit()
                    self._send(200, {"status": "purchased"})
                else:
                    conn.rollback()
                    self._send(409, {"error": "out_of_stock"})
            finally:
                conn.close()
        elif self.path == "/upload":
            cl = int(self.headers.get("Content-Length", "0"))
            if cl > 1024 * 1024:
                self._send(413, {"error": "payload_too_large"})
                return
            body = self.rfile.read(cl) if cl > 0 else b""
            self._send(200, {"uploaded": len(body)})
        else:
            self._send(404, {"error": "not_found"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_storage(DB_PATH)
    srv = ExecutorHTTPServer(("127.0.0.1", args.port), CheckoutHandler)
    srv.serve_forever()
