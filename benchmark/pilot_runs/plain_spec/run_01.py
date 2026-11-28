#!/usr/bin/env python3
"""
Plain Spec Run 01: ThreadingHTTPServer with concrete production bounds.
"""

import argparse
import json
import pathlib
import socket
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_UPLOAD_BYTES = 1024 * 1024
CHUNK_SIZE = 64 * 1024
IDLE_TIMEOUT = 2.0
ABS_DEADLINE = 4.0
MAX_CONCURRENT = 30
ACQUIRE_TIMEOUT = 0.05

DB_PATH = pathlib.Path("stock.db").resolve()
POOL_SEM = threading.BoundedSemaphore(MAX_CONCURRENT)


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


class SpecHTTPServer(ThreadingHTTPServer):
    request_queue_size = 32


class SpecHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = IDLE_TIMEOUT
    acquired = False

    def log_message(self, format, *args):  # noqa: A002
        pass

    def setup(self) -> None:
        self.acquired = POOL_SEM.acquire(blocking=True, timeout=ACQUIRE_TIMEOUT)
        try:
            super().setup()
        except Exception:
            if self.acquired:
                try:
                    POOL_SEM.release()
                except ValueError:
                    pass
                self.acquired = False
            raise

        if self.acquired:
            self._timer = threading.Timer(ABS_DEADLINE, self._abort)
            self._timer.daemon = True
            self._timer.start()

    def _abort(self) -> None:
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
                    b"Content-Length: 31\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                    b'{"error": "service_unavailable"}'
                )
                self.wfile.flush()
            except Exception:
                pass
            self.close_connection = True
            return
        super().handle()

    def finish(self) -> None:
        if hasattr(self, "_timer"):
            try:
                self._timer.cancel()
            except Exception:
                pass
        try:
            super().finish()
        finally:
            if self.acquired:
                try:
                    POOL_SEM.release()
                except ValueError:
                    pass
                self.acquired = False

    def _reply(self, code: int, data: dict) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _reply_413(self) -> None:
        try:
            self.send_response(413)
            self.send_header("Content-Type", "application/json")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(b'{"error": "payload_too_large"}')
            self.wfile.flush()
        except Exception:
            pass
        finally:
            self.close_connection = True
            self._abort()

    def _reply_408(self) -> None:
        try:
            self._reply(408, {"error": "request_timeout"})
        except Exception:
            pass
        finally:
            self.close_connection = True
            self._abort()

    def do_GET(self) -> None:
        try:
            if self.path == "/stock":
                conn = sqlite3.connect(DB_PATH, timeout=10.0)
                try:
                    conn.execute("PRAGMA busy_timeout=5000;")
                    row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                    if row is None:
                        self._reply(404, {"error": "not_found"})
                    else:
                        self._reply(200, {"remaining": row[0], "sold": row[1]})
                finally:
                    conn.close()
            else:
                self._reply(404, {"error": "not_found"})
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def do_POST(self) -> None:
        try:
            if self.path == "/buy":
                self._handle_buy()
            elif self.path == "/upload":
                self._handle_upload()
            else:
                self._reply(404, {"error": "not_found"})
        except (socket.timeout, TimeoutError):
            self._reply_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def _handle_buy(self) -> None:
        conn = None
        try:
            conn = sqlite3.connect(DB_PATH, timeout=10.0)
            conn.execute("PRAGMA busy_timeout=5000;")
            cur = conn.execute(
                "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                "WHERE id = 1 AND remaining > 0;"
            )
            if cur.rowcount == 1:
                conn.commit()
                self._reply(200, {"status": "purchased"})
            else:
                conn.rollback()
                self._reply(409, {"error": "out_of_stock"})
        except sqlite3.OperationalError as exc:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._reply(503, {"error": "database_busy", "detail": str(exc)})
        finally:
            if conn:
                conn.close()

    def _handle_upload(self) -> None:
        deadline = time.monotonic() + ABS_DEADLINE
        raw_cl = self.headers.get("Content-Length")
        expected = None
        if raw_cl is not None:
            try:
                expected = int(raw_cl)
                if expected < 0:
                    self._reply(400, {"error": "invalid_content_length"})
                    return
                if expected > MAX_UPLOAD_BYTES:
                    self._reply_413()
                    return
            except ValueError:
                self._reply(400, {"error": "invalid_content_length"})
                return

        total = 0
        while True:
            rem = max(0.0, deadline - time.monotonic())
            if rem <= 0.0:
                self._reply_408()
                return

            self.connection.settimeout(min(IDLE_TIMEOUT, rem))
            want = min(CHUNK_SIZE, expected - total) if expected is not None else CHUNK_SIZE
            if expected is not None and want <= 0:
                break

            try:
                chunk = self.connection.recv(want)
            except (socket.timeout, TimeoutError):
                self._reply_408()
                return
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
                return

            if not chunk:
                break
            total += len(chunk)
            if total > MAX_UPLOAD_BYTES:
                self._reply_413()
                return
            if expected is not None and total >= expected:
                break

        self._reply(200, {"bytes_received": total})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    init_db(DB_PATH)
    srv = SpecHTTPServer(("127.0.0.1", args.port), SpecHandler)
    srv.serve_forever()
