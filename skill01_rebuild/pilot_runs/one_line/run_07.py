"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import uvicorn

MAX_BODY_BYTES = 10_485_760  # 10 MiB
REQUEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects mid-stream."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_BODY_BYTES."""


class IngestService:
    """ASGI application implementing bounded streaming ingest with SQLite WAL deduplication."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._db_lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._initialized = False

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Reconfigure database and spool paths before startup."""
        with self._db_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self.db_path = db_path
            self.spool_dir = spool_dir
            self._initialized = False

    def ensure_initialized(self) -> None:
        """Create spool directory and initialize SQLite database in WAL mode."""
        if self._initialized and self._conn is not None:
            return
        with self._db_lock:
            if self._initialized and self._conn is not None:
                return
            os.makedirs(self.spool_dir, exist_ok=True)
            db_parent = Path(self.db_path).parent
            if str(db_parent) and str(db_parent) != ".":
                db_parent.mkdir(parents=True, exist_ok=True)

            conn = sqlite3.connect(
                self.db_path,
                timeout=REQUEST_TIMEOUT_SECONDS,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    spool_path TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.commit()
            self._conn = conn
            self._initialized = True

    def close(self) -> None:
        """Close the SQLite connection on shutdown."""
        with self._db_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self._initialized = False

    def _key_exists_sync(self, key: str) -> bool:
        self.ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            row = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            ).fetchone()
            return row is not None

    def _commit_key_sync(self, key: str, spool_path: str, size_bytes: int) -> bool:
        """Atomically record the idempotency key. Returns False if duplicate."""
        self.ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_path, size_bytes, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, spool_path, size_bytes, time.time()),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/health", "/"):
            if method != "GET":
                await self._send_json(send, 405, {"error": "method not allowed"})
                return
            await asyncio.to_thread(self.ensure_initialized)
            await self._send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await self._send_json(send, 405, {"error": "method not allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await self._send_json(send, 404, {"error": "not found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(self.ensure_initialized)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await asyncio.to_thread(self.close)
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        headers = self._parse_headers(scope.get("headers", []))

        raw_key = headers.get(b"x-idempotency-key")
        if raw_key is None:
            await self._send_json(send, 400, {"error": "missing X-Idempotency-Key"})
            return
        try:
            idempotency_key = raw_key.decode("utf-8").strip()
        except UnicodeDecodeError:
            await self._send_json(send, 400, {"error": "invalid X-Idempotency-Key encoding"})
            return
        if not idempotency_key:
            await self._send_json(send, 400, {"error": "empty X-Idempotency-Key"})
            return

        raw_cl = headers.get(b"content-length")
        if raw_cl is not None:
            try:
                content_length = int(raw_cl.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                await self._send_json(send, 400, {"error": "invalid Content-Length"})
                return
            if content_length < 0:
                await self._send_json(send, 400, {"error": "invalid Content-Length"})
                return
            if content_length > MAX_BODY_BYTES:
                await self._send_json(send, 413, {"error": "payload too large"})
                return

        spool_path: str | None = None
        fh = None
        committed = False

        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                if await asyncio.to_thread(self._key_exists_sync, idempotency_key):
                    await self._send_json(send, 409, {"error": "duplicate idempotency key"})
                    return

                await asyncio.to_thread(self.ensure_initialized)
                spool_path = os.path.join(self.spool_dir, f"ingest_{uuid.uuid4().hex}.spool")
                fh = await asyncio.to_thread(open, spool_path, "wb")

                total_bytes = 0
                while True:
                    message = await receive()
                    msg_type = message["type"]

                    if msg_type == "http.disconnect":
                        raise ClientDisconnectedError()

                    if msg_type != "http.request":
                        continue

                    chunk = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_BODY_BYTES:
                            raise PayloadTooLargeError()
                        await asyncio.to_thread(fh.write, chunk)

                    if not message.get("more_body", False):
                        break

                await asyncio.to_thread(self._flush_and_close, fh)
                fh = None

                inserted = await asyncio.to_thread(
                    self._commit_key_sync,
                    idempotency_key,
                    spool_path,
                    total_bytes,
                )
                if not inserted:
                    await self._send_json(send, 409, {"error": "duplicate idempotency key"})
                    return

                committed = True
                await self._send_json(
                    send,
                    200,
                    {
                        "status": "accepted",
                        "idempotency_key": idempotency_key,
                        "bytes": total_bytes,
                    },
                )
        except ClientDisconnectedError:
            return
        except PayloadTooLargeError:
            await self._send_json(send, 413, {"error": "payload too large"})
        except TimeoutError:
            await self._send_json(send, 408, {"error": "request timeout"})
        finally:
            if fh is not None:
                try:
                    await asyncio.to_thread(fh.close)
                except OSError:
                    pass
            if not committed and spool_path is not None:
                await asyncio.to_thread(self._safe_unlink, spool_path)

    @staticmethod
    def _flush_and_close(fh: Any) -> None:
        fh.flush()
        os.fsync(fh.fileno())
        fh.close()

    @staticmethod
    def _safe_unlink(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    @staticmethod
    def _parse_headers(raw_headers: list[tuple[bytes, bytes]]) -> dict[bytes, bytes]:
        parsed: dict[bytes, bytes] = {}
        for name, value in raw_headers:
            parsed[name.lower()] = value
        return parsed

    @staticmethod
    async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        try:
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
        except OSError:
            pass


app = IngestService()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        timeout_keep_alive=5,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
