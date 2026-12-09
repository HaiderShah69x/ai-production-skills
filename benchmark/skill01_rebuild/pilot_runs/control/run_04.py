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

MAX_PAYLOAD_BYTES = 10_485_760  # 10 MiB
INGEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
    *,
    head_only: bool = False,
) -> None:
    """Send a JSON HTTP response over ASGI."""
    body = b"" if head_only else json.dumps(payload).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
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


def _get_header(scope: Scope, name: bytes) -> bytes | None:
    """Return the first matching header value (case-insensitive) from ASGI scope."""
    target = name.lower()
    for header_name, header_value in scope.get("headers", ()):
        if header_name.lower() == target:
            return header_value
    return None


class StreamingIngestApp:
    """Pure ASGI application for bounded, idempotent streaming payload ingestion."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._conn: sqlite3.Connection | None = None
        self._db_lock = threading.Lock()
        self._init_lock: asyncio.Lock | None = None
        self._key_lock: asyncio.Lock | None = None
        self._in_flight_keys: set[str] = set()
        self._initialized = False

    def configure(self, *, db_path: str, spool_dir: str) -> None:
        """Update database and spool directory paths before startup."""
        self.close_sync()
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._initialized = False

    def close_sync(self) -> None:
        """Close the SQLite connection if open."""
        with self._db_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None
            self._initialized = False

    def _init_resources_sync(self) -> None:
        """Initialize spool directory and SQLite WAL database."""
        os.makedirs(self.spool_dir, exist_ok=True)
        db_parent = Path(self.db_path).resolve().parent
        os.makedirs(db_parent, exist_ok=True)

        with self._db_lock:
            if self._conn is None:
                conn = sqlite3.connect(
                    self.db_path,
                    check_same_thread=False,
                    timeout=5.0,
                )
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.execute("PRAGMA busy_timeout=5000;")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        key TEXT PRIMARY KEY,
                        created_at REAL NOT NULL,
                        size_bytes INTEGER NOT NULL,
                        spool_path TEXT NOT NULL
                    );
                    """
                )
                conn.commit()
                self._conn = conn
            self._initialized = True

    async def _ensure_initialized(self) -> None:
        """Lazily initialize database and spool directory."""
        if self._initialized and self._conn is not None:
            return
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        async with self._init_lock:
            if not self._initialized or self._conn is None:
                await asyncio.to_thread(self._init_resources_sync)

    def _key_exists_sync(self, key: str) -> bool:
        """Check whether an idempotency key is already committed in SQLite."""
        with self._db_lock:
            if self._conn is None:
                raise RuntimeError("Database connection is not initialized")
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cur.fetchone() is not None

    def _commit_key_sync(self, key: str, size_bytes: int, spool_path: str) -> bool:
        """Atomically record an idempotency key. Returns False on duplicate conflict."""
        with self._db_lock:
            if self._conn is None:
                raise RuntimeError("Database connection is not initialized")
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, created_at, size_bytes, spool_path)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, time.time(), size_bytes, spool_path),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    async def _acquire_key(self, key: str) -> bool:
        """Reserve an in-flight key if not already in-flight or committed."""
        if self._key_lock is None:
            self._key_lock = asyncio.Lock()
        async with self._key_lock:
            if key in self._in_flight_keys:
                return False
            exists = await asyncio.to_thread(self._key_exists_sync, key)
            if exists:
                return False
            self._in_flight_keys.add(key)
            return True

    def _release_key(self, key: str) -> None:
        """Release an in-flight key reservation."""
        self._in_flight_keys.discard(key)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI entrypoint."""
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        await self._ensure_initialized()

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if path in ("/", "/health"):
            if method in ("GET", "HEAD"):
                await _send_json(
                    send,
                    200,
                    {"status": "ok"},
                    head_only=(method == "HEAD"),
                )
            else:
                await _send_json(send, 405, {"error": "method_not_allowed"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "method_not_allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "not_found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    await self._ensure_initialized()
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
                await asyncio.to_thread(self.close_sync)
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Stream, validate, spool, and deduplicate POST /api/v1/ingest."""
        raw_key = _get_header(scope, b"x-idempotency-key")
        if raw_key is None:
            await _send_json(send, 400, {"error": "missing_idempotency_key"})
            return
        try:
            idempotency_key = raw_key.decode("utf-8").strip()
        except UnicodeDecodeError:
            await _send_json(send, 400, {"error": "invalid_idempotency_key"})
            return
        if not idempotency_key:
            await _send_json(send, 400, {"error": "empty_idempotency_key"})
            return

        raw_content_length = _get_header(scope, b"content-length")
        if raw_content_length is not None:
            try:
                content_length = int(raw_content_length.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                await _send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length < 0:
                await _send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length > MAX_PAYLOAD_BYTES:
                await _send_json(send, 413, {"error": "payload_too_large"})
                return

        acquired = await self._acquire_key(idempotency_key)
        if not acquired:
            await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
            return

        spool_id = uuid.uuid4().hex
        tmp_path = os.path.join(self.spool_dir, f".{spool_id}.tmp")
        final_path = os.path.join(self.spool_dir, f"{spool_id}.dat")

        file_obj = None
        total_bytes = 0
        completed = False
        client_disconnected = False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + INGEST_TIMEOUT_SECONDS

        try:
            file_obj = await asyncio.to_thread(open, tmp_path, "wb")

            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError("Ingestion deadline exceeded")

                message = await asyncio.wait_for(receive(), timeout=remaining)
                msg_type = message["type"]

                if msg_type == "http.disconnect":
                    client_disconnected = True
                    return

                if msg_type != "http.request":
                    continue

                chunk: bytes = message.get("body", b"")
                if chunk:
                    if total_bytes + len(chunk) > MAX_PAYLOAD_BYTES:
                        await self._cleanup_file(file_obj, tmp_path)
                        file_obj = None
                        await _send_json(send, 413, {"error": "payload_too_large"})
                        return

                    total_bytes += len(chunk)
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        raise TimeoutError("Ingestion deadline exceeded")
                    await asyncio.wait_for(
                        asyncio.to_thread(file_obj.write, chunk),
                        timeout=remaining,
                    )

                if not message.get("more_body", False):
                    break

            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("Ingestion deadline exceeded")

            await asyncio.wait_for(
                asyncio.to_thread(self._finalize_spool_sync, file_obj, tmp_path, final_path),
                timeout=remaining,
            )
            file_obj = None

            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("Ingestion deadline exceeded")

            committed = await asyncio.wait_for(
                asyncio.to_thread(self._commit_key_sync, idempotency_key, total_bytes, final_path),
                timeout=remaining,
            )
            if not committed:
                await asyncio.to_thread(self._unlink_quietly, final_path)
                await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
                return

            completed = True
            await _send_json(
                send,
                200,
                {
                    "status": "ok",
                    "idempotency_key": idempotency_key,
                    "bytes": total_bytes,
                },
            )

        except TimeoutError:
            await self._cleanup_file(file_obj, tmp_path)
            file_obj = None
            await asyncio.to_thread(self._unlink_quietly, final_path)
            if not client_disconnected:
                try:
                    await _send_json(send, 408, {"error": "request_timeout"})
                except Exception:
                    pass
        except Exception:
            await self._cleanup_file(file_obj, tmp_path)
            file_obj = None
            await asyncio.to_thread(self._unlink_quietly, final_path)
            if not client_disconnected:
                try:
                    await _send_json(send, 500, {"error": "internal_server_error"})
                except Exception:
                    pass
        finally:
            if not completed:
                await self._cleanup_file(file_obj, tmp_path)
                file_obj = None
                await asyncio.to_thread(self._unlink_quietly, final_path)
            self._release_key(idempotency_key)

    @staticmethod
    def _finalize_spool_sync(file_obj: Any, tmp_path: str, final_path: str) -> None:
        """Flush, fsync, close, and atomically rename the spool file."""
        file_obj.flush()
        os.fsync(file_obj.fileno())
        file_obj.close()
        os.replace(tmp_path, final_path)

    @staticmethod
    def _unlink_quietly(path: str) -> None:
        """Remove a file if it exists, ignoring missing-file errors."""
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    async def _cleanup_file(self, file_obj: Any, path: str) -> None:
        """Close an open file handle and delete its partial file."""
        def _close_and_unlink() -> None:
            if file_obj is not None:
                try:
                    file_obj.close()
                except Exception:
                    pass
            self._unlink_quietly(path)

        await asyncio.to_thread(_close_and_unlink)


app = StreamingIngestApp()


def main() -> None:
    """CLI entrypoint for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    args = parser.parse_args()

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
