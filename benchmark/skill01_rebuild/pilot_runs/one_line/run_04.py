"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Awaitable, Callable

import uvicorn

MAX_BODY_BYTES = 10_485_760  # 10 MiB strict cap
REQUEST_TIMEOUT_SECONDS = 5.0
FILE_BUFFER_BYTES = 65_536  # 64 KiB write buffer

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


def _unlink_quiet(path: str | None) -> None:
    """Remove a temporary file if it exists, ignoring missing-file errors."""
    if not path:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


class IngestASGIApp:
    """Pure ASGI 3.0 application for bounded, idempotent streaming ingestion."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._conn: sqlite3.Connection | None = None
        self._initialized = False
        self._init_lock: asyncio.Lock | None = None
        self._db_async_lock: asyncio.Lock | None = None
        self._thread_lock = threading.Lock()

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update database and spool directory paths prior to startup."""
        self.db_path = db_path
        self.spool_dir = spool_dir

    def _get_locks(self) -> tuple[asyncio.Lock, asyncio.Lock]:
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        if self._db_async_lock is None:
            self._db_async_lock = asyncio.Lock()
        return self._init_lock, self._db_async_lock

    def _init_sync(self) -> None:
        os.makedirs(self.spool_dir, exist_ok=True)
        db_parent = os.path.dirname(os.path.abspath(self.db_path))
        if db_parent:
            os.makedirs(db_parent, exist_ok=True)

        with self._thread_lock:
            if self._conn is not None:
                return
            conn = sqlite3.connect(
                self.db_path,
                timeout=5.0,
                check_same_thread=False,
                isolation_level=None,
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
                )
                """
            )
            self._conn = conn
            self._initialized = True

    async def ensure_initialized(self) -> None:
        """Lazily initialize spool directory and SQLite WAL database."""
        if self._initialized and self._conn is not None:
            return
        init_lock, _ = self._get_locks()
        async with init_lock:
            if not self._initialized or self._conn is None:
                await asyncio.to_thread(self._init_sync)

    def _close_sync(self) -> None:
        with self._thread_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                finally:
                    self._conn = None
                    self._initialized = False

    async def close(self) -> None:
        """Close the SQLite connection on shutdown."""
        await asyncio.to_thread(self._close_sync)

    def _key_exists_sync(self, key: str) -> bool:
        with self._thread_lock:
            conn = self._conn
            if conn is None:
                return False
            cur = conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    def _commit_key_sync(
        self, key: str, temp_path: str, final_path: str, size_bytes: int
    ) -> bool:
        with self._thread_lock:
            conn = self._conn
            if conn is None:
                raise RuntimeError("Database connection is not initialized")
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_path, size_bytes, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, final_path, size_bytes, time.time()),
                )
                os.replace(temp_path, final_path)
                conn.execute("COMMIT")
                return True
            except sqlite3.IntegrityError:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                return False
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    async def _send_json(
        self,
        send: ASGISend,
        status: int,
        payload: dict[str, Any],
        close_conn: bool = False,
    ) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers: list[tuple[bytes, bytes]] = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
        ]
        if close_conn:
            headers.append((b"connection", b"close"))
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": headers,
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": body,
                "more_body": False,
            }
        )

    async def _handle_lifespan(self, receive: ASGIReceive, send: ASGISend) -> None:
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await self.ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send(
                        {
                            "type": "lifespan.startup.failed",
                            "message": str(exc),
                        }
                    )
                    return
            elif msg_type == "lifespan.shutdown":
                try:
                    await self.close()
                finally:
                    await send({"type": "lifespan.shutdown.complete"})
                return

    async def __call__(
        self, scope: dict[str, Any], receive: ASGIReceive, send: ASGISend
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        await self.ensure_initialized()

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await self._send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await self._send_json(send, 405, {"error": "Method not allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await self._send_json(send, 404, {"error": "Not found"})

    async def _handle_ingest(
        self, scope: dict[str, Any], receive: ASGIReceive, send: ASGISend
    ) -> None:
        headers_raw: list[tuple[bytes, bytes]] = scope.get("headers", [])
        idempotency_key: str | None = None
        content_length_raw: bytes | None = None

        for name, value in headers_raw:
            lower_name = name.lower()
            if lower_name == b"x-idempotency-key":
                try:
                    idempotency_key = value.decode("utf-8").strip()
                except UnicodeDecodeError:
                    await self._send_json(
                        send, 400, {"error": "Invalid X-Idempotency-Key encoding"}
                    )
                    return
            elif lower_name == b"content-length":
                content_length_raw = value

        if not idempotency_key:
            await self._send_json(
                send, 400, {"error": "Missing or empty X-Idempotency-Key header"}
            )
            return

        if content_length_raw is not None:
            try:
                declared_length = int(content_length_raw.decode("ascii").strip())
            except (ValueError, UnicodeDecodeError):
                await self._send_json(
                    send, 400, {"error": "Invalid Content-Length header"}
                )
                return
            if declared_length < 0:
                await self._send_json(
                    send, 400, {"error": "Negative Content-Length header"}
                )
                return
            if declared_length > MAX_BODY_BYTES:
                await self._send_json(
                    send,
                    413,
                    {"error": "Payload Too Large"},
                    close_conn=True,
                )
                return

        _, db_lock = self._get_locks()

        # Fast-path duplicate check before opening any spool file.
        async with db_lock:
            exists = await asyncio.to_thread(self._key_exists_sync, idempotency_key)
        if exists:
            await self._send_json(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
                close_conn=True,
            )
            return

        temp_path = os.path.join(self.spool_dir, f".tmp-{uuid.uuid4().hex}")
        final_path = os.path.join(self.spool_dir, f"ingest-{uuid.uuid4().hex}.bin")
        fh = None
        committed = False
        total_bytes = 0

        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                fh = await asyncio.to_thread(
                    open, temp_path, "wb", buffering=FILE_BUFFER_BYTES
                )

                while True:
                    message = await receive()
                    msg_type = message.get("type")

                    if msg_type == "http.disconnect":
                        # Client disconnected mid-stream: abort and clean up immediately.
                        return

                    if msg_type != "http.request":
                        continue

                    chunk: bytes = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_BODY_BYTES:
                            await asyncio.to_thread(fh.close)
                            fh = None
                            await asyncio.to_thread(_unlink_quiet, temp_path)
                            await self._send_json(
                                send,
                                413,
                                {"error": "Payload Too Large"},
                                close_conn=True,
                            )
                            return

                        await asyncio.to_thread(fh.write, chunk)
                        del chunk

                    if not message.get("more_body", False):
                        break

                def _flush_and_close(file_obj: Any) -> None:
                    file_obj.flush()
                    os.fsync(file_obj.fileno())
                    file_obj.close()

                await asyncio.to_thread(_flush_and_close, fh)
                fh = None

                async with db_lock:
                    committed = await asyncio.to_thread(
                        self._commit_key_sync,
                        idempotency_key,
                        temp_path,
                        final_path,
                        total_bytes,
                    )

                if not committed:
                    await asyncio.to_thread(_unlink_quiet, temp_path)
                    await self._send_json(
                        send,
                        409,
                        {"error": "Duplicate X-Idempotency-Key"},
                    )
                    return

                await self._send_json(
                    send,
                    201,
                    {
                        "status": "ingested",
                        "idempotency_key": idempotency_key,
                        "bytes": total_bytes,
                    },
                )

        except TimeoutError:
            if fh is not None:
                try:
                    await asyncio.to_thread(fh.close)
                except OSError:
                    pass
                fh = None
            await asyncio.to_thread(_unlink_quiet, temp_path)
            try:
                await self._send_json(
                    send,
                    408,
                    {"error": "Request Timeout"},
                    close_conn=True,
                )
            except Exception:
                pass
        finally:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
                fh = None
            if not committed:
                _unlink_quiet(temp_path)


app = IngestASGIApp(
    db_path=os.environ.get("INGEST_DB_PATH", "dedup.db"),
    spool_dir=os.environ.get("INGEST_SPOOL_DIR", "./spool"),
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path (default: dedup.db)")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory (default: ./spool)")
    args = parser.parse_args()

    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        timeout_keep_alive=5,
        access_log=False,
    )


if __name__ == "__main__":
    main()
