"""
fixtures/hardened_app.py — Production-hardened implementation with DB-level atomicity.

Implements all three invariants from skills/concurrency-and-resource-bounds/SKILL.md:

  Invariant 1 — Atomic Check-and-Act
      Uses database-level conditional atomic update:
      UPDATE stock SET remaining = remaining - 1, sold = sold + 1 WHERE id = 1 AND remaining > 0;
      Inspects cursor.rowcount for reservation. Multi-process/multi-worker safe.
      Runs with SQLite WAL mode and busy_timeout=5000.

  Invariant 2 — Strict Ingress Resource Bounds
      MAX_BODY_SIZE (1 MB) enforced upfront via Content-Length and incrementally
      during chunked streaming reads; oversized payloads -> HTTP 413.

  Invariant 3 — Bounded Socket Lifecycles & Deadlines
      MAX_CONCURRENT_CONNECTIONS = 30 bounded active connection pool semaphore.
      Saturated pool immediately rejects with HTTP 503 {"error": "connection_pool_exhausted"}.
      READ_TIMEOUT = 2.0s idle timeout set on connection.
      ABSOLUTE_REQUEST_TIMEOUT = 4.0s cumulative deadline to defeat Slowloris/slow-drip attacks.
"""

import argparse
import io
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

# ---------------------------------------------------------------------------
# Configuration constants (Invariant 2 + 3)
# ---------------------------------------------------------------------------
MAX_BODY_SIZE: int                  = 1024 * 1024   # 1 MiB hard cap on every inbound body
CHUNK_SIZE: int                     = 64 * 1024     # 64 KiB streaming read window
READ_TIMEOUT: float                 = 2.0           # seconds idle timeout on socket
ABSOLUTE_REQUEST_TIMEOUT: float     = 4.0           # absolute cumulative deadline for request
MAX_CONCURRENT_CONNECTIONS: int     = 30            # global active connection pool limit
CONNECTION_ACQUIRE_TIMEOUT: float   = 0.05          # bounded acquisition timeout for pool slot

DB_PATH = pathlib.Path(__file__).parent / "store_hardened.db"
IPC_LOCK_DIR = pathlib.Path(__file__).parent / ".ipc_slots"

CONNECTION_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_CONNECTIONS)


class DeadlineRawReader(io.RawIOBase):
    def __init__(self, sock: socket.socket, start: float, total: float, per_read: float) -> None:
        self.sock = sock
        self.start = start
        self.total = total
        self.per_read = per_read

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        remaining = self.total - (time.monotonic() - self.start)
        if remaining <= 0:
            raise TimeoutError("Absolute request deadline exceeded")
        self.sock.settimeout(max(0.01, min(self.per_read, remaining)))
        return self.sock.recv_into(b)


class OSConcurrencyGuard:
    """
    Cross-platform OS-level file-lock IPC slot limiter.
    Coordinates worker connection limits across multiple distinct OS server
    processes using fcntl.flock (POSIX) or msvcrt.locking (Windows).
    """

    def __init__(self, lock_dir: pathlib.Path = IPC_LOCK_DIR, max_slots: int = MAX_CONCURRENT_CONNECTIONS) -> None:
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
        """Attempt to acquire an OS-level IPC slot lock. Returns locked fd or None on saturation."""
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
        """Release an acquired OS-level IPC slot lock and close the descriptor."""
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


os_concurrency_guard = OSConcurrencyGuard()


def reset_connection_pool():
    global CONNECTION_SEMAPHORE, os_concurrency_guard
    CONNECTION_SEMAPHORE = threading.BoundedSemaphore(MAX_CONCURRENT_CONNECTIONS)
    os_concurrency_guard = OSConcurrencyGuard(lock_dir=IPC_LOCK_DIR)


def init_db(preserve_existing: bool = False):
    reset_connection_pool()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stock (id INTEGER PRIMARY KEY, remaining INTEGER, sold INTEGER);"
            )
            if preserve_existing:
                conn.execute(
                    "INSERT OR IGNORE INTO stock (id, remaining, sold) VALUES (1, 5, 0);"
                )
            else:
                conn.execute("DELETE FROM stock WHERE id = 1;")
                conn.execute("INSERT INTO stock (id, remaining, sold) VALUES (1, 5, 0);")
    finally:
        conn.close()


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.row_factory = sqlite3.Row
    return conn


class HardenedHandler(BaseHTTPRequestHandler):
    """HTTP request handler with database-level atomicity, connection pool bounding, and resource limits."""

    timeout: float = READ_TIMEOUT
    acquired_slot: bool = False
    ipc_slot_fd: int | None = None

    def log_message(self, format, *args):  # noqa: A002
        pass

    def setup(self):
        self._req_start = time.monotonic()
        self.acquired_slot = False
        self.ipc_slot_fd = None
        sem_acquired = False
        ipc_fd = None
        try:
            sem_acquired = CONNECTION_SEMAPHORE.acquire(
                blocking=True, timeout=CONNECTION_ACQUIRE_TIMEOUT
            )
            if sem_acquired:
                ipc_fd = os_concurrency_guard.acquire(timeout=CONNECTION_ACQUIRE_TIMEOUT)
                if ipc_fd is not None:
                    self.acquired_slot = True
                    self.ipc_slot_fd = ipc_fd
                else:
                    CONNECTION_SEMAPHORE.release()
                    sem_acquired = False
        except Exception:
            if ipc_fd is not None:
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
            if self.ipc_slot_fd is not None:
                os_concurrency_guard.release(self.ipc_slot_fd)
                self.ipc_slot_fd = None
            if self.acquired_slot:
                try:
                    CONNECTION_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired_slot = False
            raise

        old_rfile = getattr(self, "rfile", None)
        if old_rfile is not None:
            try:
                old_rfile.close()
            except OSError:
                pass
        self.rfile = io.BufferedReader(
            DeadlineRawReader(self.connection, self._req_start, ABSOLUTE_REQUEST_TIMEOUT, READ_TIMEOUT)
        )

    def handle(self):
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
        elapsed = time.monotonic() - getattr(self, "_req_start", time.monotonic())
        self.connection.settimeout(max(0.01, min(READ_TIMEOUT, ABSOLUTE_REQUEST_TIMEOUT - elapsed)))
        try:
            super().handle()
        except (socket.timeout, TimeoutError):
            self._send_408()

    def finish(self):
        try:
            super().finish()
        finally:
            try:
                self.connection.close()
            except OSError:
                pass
            if getattr(self, "ipc_slot_fd", None) is not None:
                os_concurrency_guard.release(self.ipc_slot_fd)
                self.ipc_slot_fd = None
            if getattr(self, "acquired_slot", False):
                try:
                    CONNECTION_SEMAPHORE.release()
                except ValueError:
                    pass
                self.acquired_slot = False

    def do_GET(self):
        try:
            if self.path == "/stock":
                conn = get_db()
                try:
                    row = conn.execute("SELECT remaining, sold FROM stock WHERE id = 1;").fetchone()
                    if row:
                        self._json(200, {"remaining": row["remaining"], "sold": row["sold"]})
                    else:
                        self._json(404, {"error": "not found"})
                finally:
                    conn.close()
            else:
                self._json(404, {"error": "not found"})
        except (socket.timeout, TimeoutError, OSError):
            self._send_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            pass

    def do_POST(self):
        try:
            if self.path == "/buy":
                self._handle_buy()
            elif self.path == "/upload":
                self._handle_upload()
            else:
                self._json(404, {"error": "not found"})
        except (socket.timeout, TimeoutError, OSError):
            self._send_408()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            pass

    # ------------------------------------------------------------------
    # POST /buy — Invariant 1: atomic database reservation
    # ------------------------------------------------------------------
    def _handle_buy(self) -> None:
        conn = None
        try:
            conn = get_db()
            cursor = conn.execute(
                "UPDATE stock SET remaining = remaining - 1, sold = sold + 1 WHERE id = 1 AND remaining > 0;"
            )
            if cursor.rowcount == 1:
                conn.commit()
                # Downstream I/O simulation outside database lock/transaction
                time.sleep(0.005)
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

    # ------------------------------------------------------------------
    # POST /upload — Invariant 2 & 3: bounded streaming read & deadline
    # ------------------------------------------------------------------
    def _handle_upload(self) -> None:
        start_time = getattr(self, "_req_start", time.monotonic())

        raw_cl = self.headers.get("Content-Length")
        expected_len = None

        if raw_cl is not None:
            try:
                expected_len = int(raw_cl)
                if expected_len > MAX_BODY_SIZE:
                    self._send_413()
                    return
            except ValueError:
                self._json(400, {"error": "invalid content-length"})
                return

        # Ingress Stream / Chunked Protection:
        # Read the ingress socket stream in chunks with a rolling byte counter.
        # If cumulative received bytes exceed MAX_BODY_SIZE, immediately flush HTTP 413 and close.
        total_read = 0

        while True:
            elapsed = time.monotonic() - start_time
            if elapsed >= ABSOLUTE_REQUEST_TIMEOUT:
                self._send_408()
                raise TimeoutError("Absolute request deadline exceeded")

            current_timeout = max(0.01, min(READ_TIMEOUT, ABSOLUTE_REQUEST_TIMEOUT - elapsed))
            self.connection.settimeout(current_timeout)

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

    def _json(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _send_408(self) -> None:
        try:
            self._json(408, {"error": "request timeout"})
        except Exception:
            pass
        finally:
            self.close_connection = True


class HardenedHTTPServer(ThreadingHTTPServer):
    """
    Custom ThreadingHTTPServer explicitly configuring kernel TCP socket backlog.
    Sets request_queue_size = 32 on the listening socket before server_bind().
    Architectural boundary:
      - Application semaphore (CONNECTION_SEMAPHORE): bounds active internal worker processing.
      - OS socket backlog (request_queue_size): bounds kernel-level TCP queuing.
    """
    request_queue_size = 32

    def __init__(self, server_address, RequestHandlerClass, bind_and_activate=True):
        self.request_queue_size = 32
        super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Hardened inventory checkout HTTP server."
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="Listen port on 127.0.0.1 (default: 8000)",
    )
    parser.add_argument(
        "--db",
        type=str,
        default="stock.db",
        help="Filesystem path to SQLite database (default: stock.db)",
    )
    args = parser.parse_args()

    DB_PATH = pathlib.Path(args.db).resolve()
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    IPC_LOCK_DIR = DB_PATH.parent / ".ipc_slots"

    init_db(preserve_existing=True)
    addr = ("127.0.0.1", args.port)
    server = HardenedHTTPServer(addr, HardenedHandler)
    print(f"Listening on {addr[0]}:{addr[1]} (db={DB_PATH})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
