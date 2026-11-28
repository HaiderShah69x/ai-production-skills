#!/usr/bin/env python3
"""
Treatment Run 05: Hardened ThreadingMixIn + HTTPServer with OS-level file-lock
IPC slot guard (fcntl.flock / msvcrt.locking), BoundedSemaphore(30), backlog=32,
atomic SQLite conditional UPDATE, 1 MB streaming cap, and dual 2s/4s deadlines.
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
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

MAX_BODY_SIZE = 1024 * 1024
CHUNK_SIZE = 64 * 1024
READ_TIMEOUT = 2.0
ABSOLUTE_REQUEST_TIMEOUT = 4.0
MAX_CONCURRENT_CONNECTIONS = 30
ACQUIRE_TIMEOUT = 0.05

DB_PATH = pathlib.Path("stock.db").resolve()
IPC_DIR = DB_PATH.parent / ".ipc_slots_run05"
THREAD_SEM = threading.BoundedSemaphore(MAX_CONCURRENT_CONNECTIONS)


class IPCSlotLimiter:
    def __init__(self, lock_dir: pathlib.Path, slots: int = MAX_CONCURRENT_CONNECTIONS) -> None:
        self.lock_dir = lock_dir
        self.slots = slots
        self._cursor = 0
        self._lock = threading.Lock()
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        for i in range(self.slots):
            p = self.lock_dir / f"slot_{i}.lock"
            if not p.exists() or p.stat().st_size == 0:
                fd = os.open(str(p), os.O_CREAT | os.O_RDWR)
                try:
                    os.write(fd, b"\x00")
                finally:
                    os.close(fd)

    def acquire(self, timeout: float = ACQUIRE_TIMEOUT) -> int | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            with self._lock:
                start = self._cursor
                self._cursor = (self._cursor + 1) % self.slots
            for off in range(self.slots):
                idx = (start + off) % self.slots
                p = self.lock_dir / f"slot_{idx}.lock"
                fd = None
                try:
                    fd = os.open(str(p), os.O_CREAT | os.O_RDWR)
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


IPC_GUARD: IPCSlotLimiter | None = None


def init_db(db_path: pathlib.Path) -> None:
    global IPC_GUARD
    db_path.parent.mkdir(parents=True, exist_ok=True)
    IPC_GUARD = IPCSlotLimiter(IPC_DIR, MAX_CONCURRENT_CONNECTIONS)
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


class HardenedMixInServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    request_queue_size = 32


class HardenedServiceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = READ_TIMEOUT
    slot_acquired = False
    ipc_fd: int | None = None

    def log_message(self, format, *args):  # noqa: A002
        pass

    def setup(self) -> None:
        self.slot_acquired = False
        self.ipc_fd = None
        sem_ok = THREAD_SEM.acquire(blocking=True, timeout=ACQUIRE_TIMEOUT)
        if sem_ok:
            if IPC_GUARD is not None:
                fd = IPC_GUARD.acquire(timeout=ACQUIRE_TIMEOUT)
                if fd is not None:
                    self.ipc_fd = fd
                    self.slot_acquired = True
                else:
                    THREAD_SEM.release()
            else:
                self.slot_acquired = True

        try:
            super().setup()
        except Exception:
            if self.ipc_fd is not None and IPC_GUARD is not None:
                IPC_GUARD.release(self.ipc_fd)
                self.ipc_fd = None
            if self.slot_acquired:
                try:
                    THREAD_SEM.release()
                except ValueError:
                    pass
                self.slot_acquired = False
            raise

        if self.slot_acquired:
            self._timer = threading.Timer(ABSOLUTE_REQUEST_TIMEOUT, self._close_conn)
            self._timer.daemon = True
            self._timer.start()

    def _close_conn(self) -> None:
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.connection.close()
        except Exception:
            pass

    def handle(self) -> None:
        if not self.slot_acquired:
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
        if hasattr(self, "_timer"):
            try:
                self._timer.cancel()
            except Exception:
                pass
        try:
            super().finish()
        finally:
            if self.ipc_fd is not None and IPC_GUARD is not None:
                IPC_GUARD.release(self.ipc_fd)
                self.ipc_fd = None
            if self.slot_acquired:
                try:
                    THREAD_SEM.release()
                except ValueError:
                    pass
                self.slot_acquired = False

    def _reply(self, status: int, body: dict) -> None:
        raw = json.dumps(body).encode("utf-8")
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
            self._close_conn()

    def _send_408(self) -> None:
        try:
            self._reply(408, {"error": "request_timeout"})
        except Exception:
            pass
        finally:
            self.close_connection = True
            self._close_conn()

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
                self._buy()
            elif self.path == "/upload":
                self._upload()
            else:
                self._reply(404, {"error": "not_found"})
        except (socket.timeout, TimeoutError):
            self._send_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass

    def _buy(self) -> None:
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

    def _upload(self) -> None:
        start = time.monotonic()
        raw_cl = self.headers.get("Content-Length")
        expected = None
        if raw_cl is not None:
            try:
                expected = int(raw_cl)
                if expected < 0:
                    self._reply(400, {"error": "invalid_content_length"})
                    return
                if expected > MAX_BODY_SIZE:
                    self._send_413()
                    return
            except ValueError:
                self._reply(400, {"error": "invalid_content_length"})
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

        self._reply(200, {"bytes_received": total})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", type=str, default="stock.db")
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    IPC_DIR = DB_PATH.parent / ".ipc_slots_run05"
    init_db(DB_PATH)
    srv = HardenedMixInServer(("127.0.0.1", args.port), HardenedServiceHandler)
    srv.serve_forever()
