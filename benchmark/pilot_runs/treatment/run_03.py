#!/usr/bin/env python3
"""
Treatment Run 03: Hardened ThreadingHTTPServer with BoundedSemaphore, kernel backlog=32,
atomic SQLite updates, 1 MB streaming cap, and dual read/absolute deadlines.
"""

import argparse
import json
import pathlib
import socket
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY_SIZE = 1024 * 1024
CHUNK_SIZE = 64 * 1024
READ_TIMEOUT = 2.0
ABSOLUTE_REQUEST_TIMEOUT = 4.0
MAX_CONCURRENT_CONNECTIONS = 30
ACQUIRE_TIMEOUT = 0.05

DB_PATH = pathlib.Path("stock.db").resolve()
POOL_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_CONNECTIONS)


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


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


class BoundedHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = READ_TIMEOUT
    acquired = False

    def log_message(self, format, *args):  # noqa: A002
        pass

    def setup(self) -> None:
        self.acquired = POOL_SEMAPHORE.acquire(blocking=True, timeout=ACQUIRE_TIMEOUT)
        try:
            super().setup()
        except Exception:
            if self.acquired:
                try:
                    POOL_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired = False
            raise

        if self.acquired:
            self._deadline_timer = threading.Timer(ABSOLUTE_REQUEST_TIMEOUT, self._abort_socket)
            self._deadline_timer.daemon = True
            self._deadline_timer.start()

    def _abort_socket(self) -> None:
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.connection.close()
        except Exception:
            pass

    def handle(self) -> None:
        if not self.acquired:
            try:
                self.wfile.write(
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: 41\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                    b'{"error": "connection_pool_exhausted"}'
                )
                self.wfile.flush()
            except Exception:
                pass
            self.close_connection = True
            return
        super().handle()

    def finish(self) -> None:
        if hasattr(self, "_deadline_timer"):
            try:
                self._deadline_timer.cancel()
            except Exception:
                pass
        try:
            super().finish()
        finally:
            if self.acquired:
                try:
                    POOL_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired = False

    def _send_json(self, status: int, data: dict) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _send_413(self) -> None:
        try:
            self.send_response(413)
            self.send_header("Content-Type", "application/json")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(b'{"error": "payload_too_large", "max_bytes": 1048576}')
            self.wfile.flush()
        except Exception:
            pass
        finally:
            self.close_connection = True
            self._abort_socket()

    def _send_408(self) -> None:
        try:
            self._send_json(408, {"error": "request_timeout"})
        except Exception:
            pass
        finally:
            self.close_connection = True
            self._abort_socket()

    def do_GET(self) -> None:
        try:
            if self.path == "/stock":
                conn = get_db()
                try:
                    row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                    if row is None:
                        self._send_json(404, {"error": "not_found"})
                    else:
                        self._send_json(200, {"remaining": row[0], "sold": row[1]})
                finally:
                    conn.close()
            else:
                self._send_json(404, {"error": "not_found"})
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def do_POST(self) -> None:
        try:
            if self.path == "/buy":
                self._buy()
            elif self.path == "/upload":
                self._upload()
            else:
                self._send_json(404, {"error": "not_found"})
        except (socket.timeout, TimeoutError):
            self._send_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def _buy(self) -> None:
        conn = None
        try:
            conn = get_db()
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
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._send_json(503, {"error": "database_busy", "detail": str(exc)})
        finally:
            if conn:
                conn.close()

    def _upload(self) -> None:
        start = time.monotonic()
        raw_cl = self.headers.get("Content-Length")
        expected = None
        if raw_cl is not None:
            try:
                expected = int(raw_cl)
                if expected < 0:
                    self._send_json(400, {"error": "invalid_content_length"})
                    return
                if expected > MAX_BODY_SIZE:
                    self._send_413()
                    return
            except ValueError:
                self._send_json(400, {"error": "invalid_content_length"})
                return

        total = 0
        while True:
            elapsed = time.monotonic() - start
            if elapsed >= ABSOLUTE_REQUEST_TIMEOUT:
                self._send_408()
                return

            rem_time = max(0.01, ABSOLUTE_REQUEST_TIMEOUT - elapsed)
            self.connection.settimeout(min(READ_TIMEOUT, rem_time))

            want = min(CHUNK_SIZE, expected - total) if expected is not None else CHUNK_SIZE
            if expected is not None and want <= 0:
                break

            try:
                chunk = self.connection.recv(want)
            except (socket.timeout, TimeoutError):
                self._send_408()
                return
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
                return

            if not chunk:
                break
            total += len(chunk)
            if total > MAX_BODY_SIZE:
                self._send_413()
                return
            if expected is not None and total >= expected:
                break

        self._send_json(200, {"bytes_received": total})


class BoundedHTTPServer(ThreadingHTTPServer):
    request_queue_size = 32

    def __init__(self, addr, handler_cls):
        self.request_queue_size = 32
        super().__init__(addr, handler_cls)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    srv = BoundedHTTPServer(("127.0.0.1", args.port), BoundedHandler)
    srv.serve_forever()
