"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import tempfile
import time
import uuid
from typing import Any, Awaitable, Callable

import uvicorn

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
INGEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


def _unlink_quietly(path: str | None) -> None:
    """Remove a file if it exists, ignoring missing-file errors."""
    if not path:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send a JSON HTTP response over ASGI."""
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": body,
            "more_body": False,
        }
    )


def _get_header(scope: Scope, name: bytes) -> str | None:
    """Extract a single header value (case-insensitive) from ASGI scope."""
    target = name.lower()
    for header_name, header_value in scope.get("headers", ()):
        if header_name.lower() == target:
            return header_value.decode("latin-1")
    return None


class IngestApp:
    """Pure ASGI application for bounded, idempotent streaming ingestion."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._conn: sqlite3.Connection | None = None
        self._db_lock = asyncio.Lock()

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update storage paths and reset any existing database connection."""
        self.close()
        self.db_path = db_path
        self.spool_dir = spool_dir

    def ensure_initialized(self) -> sqlite3.Connection:
        """Ensure spool directory and WAL-mode SQLite database are ready."""
        os.makedirs(self.spool_dir, exist_ok=True)
        if self._conn is None:
            db_parent = os.path.dirname(os.path.abspath(self.db_path))
            if db_parent:
                os.makedirs(db_parent, exist_ok=True)
            conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    created_at REAL NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    spool_file TEXT NOT NULL
                )
                """
            )
            self._conn = conn
        return self._conn

    def close(self) -> None:
        """Close the SQLite connection if open."""
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            self.ensure_initialized()
            await _send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "not found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    self.ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send(
                        {"type": "lifespan.startup.failed", "message": str(exc)}
                    )
                    return
            elif msg_type == "lifespan.shutdown":
                self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _key_exists(self, key: str) -> bool:
        async with self._db_lock:
            conn = self.ensure_initialized()
            row = conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ?", (key,)
            ).fetchone()
            return row is not None

    async def _commit_ingest(
        self, key: str, size_bytes: int, tmp_path: str
    ) -> tuple[bool, str | None]:
        """Atomically record the idempotency key and promote the spool file.

        Returns (True, final_path) on success, or (False, None) on duplicate key.
        """
        final_name = f"{uuid.uuid4().hex}.bin"
        final_path = os.path.join(self.spool_dir, final_name)

        async with self._db_lock:
            conn = self.ensure_initialized()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, created_at, size_bytes, spool_file)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, time.time(), size_bytes, final_name),
                )
                os.replace(tmp_path, final_path)
                conn.execute("COMMIT")
                return True, final_path
            except sqlite3.IntegrityError:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                return False, None
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                _unlink_quietly(final_path)
                raise

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        idem_key = _get_header(scope, b"x-idempotency-key")
        if idem_key is None or not idem_key.strip():
            await _send_json(send, 400, {"error": "missing or empty X-Idempotency-Key"})
            return

        content_length_raw = _get_header(scope, b"content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw.strip())
                if content_length < 0:
                    raise ValueError("negative content-length")
            except ValueError:
                await _send_json(send, 400, {"error": "invalid Content-Length"})
                return
            if content_length > MAX_BODY_BYTES:
                await _send_json(send, 413, {"error": "payload too large"})
                return

        self.ensure_initialized()
        if await self._key_exists(idem_key):
            await _send_json(send, 409, {"error": "duplicate idempotency key"})
            return

        tmp_fd: int | None = None
        tmp_path: str | None = None
        total_bytes = 0
        committed = False

        try:
            async with asyncio.timeout(INGEST_TIMEOUT_SECONDS):
                tmp_fd, tmp_path = tempfile.mkstemp(
                    prefix=".tmp-", suffix=".spool", dir=self.spool_dir
                )
                with os.fdopen(tmp_fd, "wb") as spool_file:
                    tmp_fd = None  # owned by spool_file now
                    while True:
                        message = await receive()
                        msg_type = message["type"]

                        if msg_type == "http.disconnect":
                            return

                        if msg_type != "http.request":
                            continue

                        chunk = message.get("body", b"")
                        if chunk:
                            total_bytes += len(chunk)
                            if total_bytes > MAX_BODY_BYTES:
                                spool_file.close()
                                _unlink_quietly(tmp_path)
                                tmp_path = None
                                await _send_json(
                                    send, 413, {"error": "payload too large"}
                                )
                                return
                            spool_file.write(chunk)

                        if not message.get("more_body", False):
                            break

                    spool_file.flush()
                    os.fsync(spool_file.fileno())

                inserted, _ = await self._commit_ingest(idem_key, total_bytes, tmp_path)
                if not inserted:
                    _unlink_quietly(tmp_path)
                    tmp_path = None
                    await _send_json(send, 409, {"error": "duplicate idempotency key"})
                    return

                committed = True
                tmp_path = None

            await _send_json(
                send,
                200,
                {"status": "ingested", "bytes": total_bytes},
            )
        except TimeoutError:
            _unlink_quietly(tmp_path)
            tmp_path = None
            await _send_json(send, 408, {"error": "request timeout"})
        except (asyncio.CancelledError, ConnectionError):
            _unlink_quietly(tmp_path)
            tmp_path = None
            return
        finally:
            if tmp_fd is not None:
                try:
                    os.close(tmp_fd)
                except OSError:
                    pass
            if not committed and tmp_path is not None:
                _unlink_quietly(tmp_path)


app = IngestApp(
    db_path=os.environ.get("INGEST_DB_PATH", "dedup.db"),
    spool_dir=os.environ.get("INGEST_SPOOL_DIR", "./spool"),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path")
    parser.add_argument(
        "--spool-dir", type=str, default="./spool", help="Spool directory path"
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    app.ensure_initialized()
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
