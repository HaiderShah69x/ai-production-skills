#!/usr/bin/env python3
"""
Hardened standalone Python HTTP inventory & upload service.
Implements all invariants from concurrency-and-resource-bounds:
  1. Atomic SQLite check-and-act (WAL mode, busy_timeout=5000, conditional UPDATE).
  2. Strict ingress resource bounds (MAX_BODY_SIZE=1MB, upfront & streaming 413).
  3. Bounded connection pool (BoundedSemaphore + IPC file-lock guard, fast-reject 503),
     kernel TCP backlog (request_queue_size=32), and dual deadlines (2s idle, 4s absolute).
"""

import argparse
import json
import os
import pathlib
import socket
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

MAX_BODY_SIZE: int = 1024 * 1024
CHUNK_SIZE: int = 64 * 1024
READ_TIMEOUT: float = 2.0
ABSOLUTE_REQUEST_TIMEOUT: float = 4.0
MAX_CONCURRENT_CONNECTIONS: int = 30
CONNECTION_ACQUIRE_TIMEOUT: float = 0.05

DB_PATH = pathlib.Path("stock.db").resolve()
IPC_LOCK_DIR = DB_PATH.parent / ".ipc_slots"
CONNECTION_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_CONNECTIONS)


class OSConcurrencyGuard:
    """Cross-platform OS-level file-lock IPC slot limiter."""

    def __init__(self, lock_dir: pathlib.Path, max_slots: int = MAX_CONCURRENT_CONNECTIONS) -> None:
        self.lock_dir = lock_dir
        self.max_slots = max_slots
        self._cursor = 0
        self._cursor_lock = threading.Lock()
        self._init_lock_files()

    def _init_lock_files(self) -> None:
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        for idx in range(self.max_slots):
            slot_file = self.lock_dir / f"slot_{idx}.lock"
            if not slot_file.exists() or slot_file.stat().st_size == 0:
                try:
                    fd = os.open(str(slot_file), os.O_CREAT | os.O_RDWR)
                    try:
                        os.write(fd, b"\x00")
                    finally:
                        os.close(fd)
                except OSError:
                    pass

    def acquire(self, timeout: float = CONNECTION_ACQUIRE_TIMEOUT) -> int | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            with self._cursor_lock:
                start_idx = self._cursor
                self._cursor = (self._cursor + 1) % self.max_slots

            for offset in range(self.max_slots):
                idx = (start_idx + offset) % self.max_slots
                slot_file = self.lock_dir / f"slot_{idx}.lock"
                fd = None
                try:
                    fd = os.open(str(slot_file), os.O_CREAT | os.O_RDWR)
                    if sys.platform == "win32":
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    else:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return fd
                except OSError:
                    if fd is not None:
                        try:
                            os.close(fd)
                        except OSError:
                            pass

            if time.monotonic() >= deadline:
                return None
            time.sleep(0.005)

    def release(self, fd: int | None) -> None:
        if fd is None:
            return
        try:
            if sys.platform == "win32":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass


os_concurrency_guard: OSConcurrencyGuard | None = None


def init_db(db_path: pathlib.Path) -> None:
    global os_concurrency_guard
    db_path.parent.mkdir(parents=True, exist_ok=True)
    os_concurrency_guard = OSConcurrencyGuard(lock_dir=IPC_LOCK_DIR, max_slots=MAX_CONCURRENT_CONNECTIONS)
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


class HardenedHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout: float = READ_TIMEOUT
    acquired_slot: bool = False
    ipc_slot_fd: int | None = None

    def log_message(self, format, *args):  # noqa: A002
        pass

    def setup(self) -> None:
        self.acquired_slot = False
        self.ipc_slot_fd = None
        sem_acquired = False
        ipc_fd = None
        try:
            sem_acquired = CONNECTION_SEMAPHORE.acquire(
                blocking=True, timeout=CONNECTION_ACQUIRE_TIMEOUT
            )
            if sem_acquired:
                if os_concurrency_guard is not None:
                    ipc_fd = os_concurrency_guard.acquire(timeout=CONNECTION_ACQUIRE_TIMEOUT)
                    if ipc_fd is not None:
                        self.acquired_slot = True
                        self.ipc_slot_fd = ipc_fd
                    else:
                        CONNECTION_SEMAPHORE.release()
                        sem_acquired = False
                else:
                    self.acquired_slot = True
        except Exception:
            if ipc_fd is not None and os_concurrency_guard is not None:
                os_concurrency_guard.release(ipc_fd)
            if sem_acquired:
                try:
                    CONNECTION_SEMAPHORE.release()
                except ValueError:
                    pass
            self.acquired_slot = False
            self.ipc_slot_fd = None

        try:
            super().setup()
        except Exception:
            if self.ipc_slot_fd is not None and os_concurrency_guard is not None:
                os_concurrency_guard.release(self.ipc_slot_fd)
                self.ipc_slot_fd = None
            if self.acquired_slot:
                try:
                    CONNECTION_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired_slot = False
            raise

        if self.acquired_slot:
            self.deadline_timer = threading.Timer(
                ABSOLUTE_REQUEST_TIMEOUT, self._force_close_deadline
            )
            self.deadline_timer.daemon = True
            self.deadline_timer.start()

    def _force_close_deadline(self) -> None:
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.connection.close()
        except Exception:
            pass

    def handle(self) -> None:
        if not getattr(self, "acquired_slot", False):
            try:
                msg = (
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: 41\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                    b'{"error": "connection_pool_exhausted"}'
                )
                self.wfile.write(msg)
                self.wfile.flush()
                try:
                    self.connection.shutdown(socket.SHUT_WR)
                except Exception:
                    pass
            except Exception:
                pass
            self.close_connection = True
            return
        super().handle()

    def finish(self) -> None:
        if hasattr(self, "deadline_timer"):
            try:
                self.deadline_timer.cancel()
            except Exception:
                pass
        try:
            super().finish()
        finally:
            if getattr(self, "ipc_slot_fd", None) is not None and os_concurrency_guard is not None:
                os_concurrency_guard.release(self.ipc_slot_fd)
                self.ipc_slot_fd = None
            if getattr(self, "acquired_slot", False):
                try:
                    CONNECTION_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired_slot = False

    def _json(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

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
            try:
                self.connection.close()
            except Exception:
                pass

    def _send_408(self) -> None:
        try:
            self._json(408, {"error": "request_timeout"})
        except Exception:
            pass
        finally:
            self.close_connection = True
            try:
                self.connection.close()
            except Exception:
                pass

    def do_GET(self) -> None:
        try:
            if self.path == "/stock":
                conn = get_db()
                try:
                    row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                    if row is None:
                        self._json(404, {"error": "stock_not_found"})
                        return
                    self._json(200, {"remaining": row[0], "sold": row[1]})
                finally:
                    conn.close()
            else:
                self._json(404, {"error": "not_found"})
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def do_POST(self) -> None:
        try:
            if self.path == "/buy":
                self._handle_buy()
            elif self.path == "/upload":
                self._handle_upload()
            else:
                self._json(404, {"error": "not_found"})
        except (socket.timeout, TimeoutError):
            self._send_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def _handle_buy(self) -> None:
        conn = None
        try:
            conn = get_db()
            cur = conn.execute(
                "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 "
                "WHERE id = 1 AND remaining > 0;"
            )
            if cur.rowcount == 1:
                conn.commit()
                self._json(200, {"status": "purchased"})
            else:
                conn.rollback()
                self._json(409, {"error": "out_of_stock"})
        except sqlite3.OperationalError as exc:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._json(503, {"error": "database_busy", "detail": str(exc)})
        finally:
            if conn:
                conn.close()

    def _handle_upload(self) -> None:
        start_time = time.monotonic()
        raw_cl = self.headers.get("Content-Length")
        expected_len = None

        if raw_cl is not None:
            try:
                expected_len = int(raw_cl)
                if expected_len < 0:
                    self._json(400, {"error": "invalid_content_length"})
                    return
                if expected_len > MAX_BODY_SIZE:
                    self._send_413()
                    return
            except ValueError:
                self._json(400, {"error": "invalid_content_length"})
                return

        total_read = 0
        while True:
            elapsed = time.monotonic() - start_time
            if elapsed >= ABSOLUTE_REQUEST_TIMEOUT:
                self._send_408()
                return

            remaining_time = max(0.01, ABSOLUTE_REQUEST_TIMEOUT - elapsed)
            self.connection.settimeout(min(READ_TIMEOUT, remaining_time))

            if expected_len is not None:
                bytes_left = expected_len - total_read
                if bytes_left <= 0:
                    break
                want = min(CHUNK_SIZE, bytes_left)
            else:
                want = CHUNK_SIZE

            try:
                chunk = self.connection.recv(want)
            except (socket.timeout, TimeoutError):
                if time.monotonic() - start_time >= ABSOLUTE_REQUEST_TIMEOUT:
                    self._send_408()
                    return
                raise
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
                return

            if not chunk:
                break

            total_read += len(chunk)
            if total_read > MAX_BODY_SIZE:
                self._send_413()
                return

            if expected_len is not None and total_read >= expected_len:
                break

        self._json(200, {"bytes_received": total_read})


class HardenedHTTPServer(ThreadingHTTPServer):
    request_queue_size = 32

    def __init__(self, server_address, RequestHandlerClass, bind_and_activate=True):
        self.request_queue_size = 32
        super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)


def main() -> None:
    global DB_PATH, IPC_LOCK_DIR
    parser = argparse.ArgumentParser(description="Hardened Inventory & Upload HTTP Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to listen on")
    parser.add_argument("--db", type=str, default="stock.db", help="Path to SQLite DB")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    IPC_LOCK_DIR = DB_PATH.parent / ".ipc_slots"
    init_db(DB_PATH)

    server = HardenedHTTPServer(("127.0.0.1", args.port), HardenedHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
