"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import time
import uuid
from typing import Any, Awaitable, Callable

import uvicorn

MAX_PAYLOAD_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
INGEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


async def send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send a JSON HTTP response over ASGI."""
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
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
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    """Return the decoded value of the first matching lowercase header, or None."""
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _safe_unlink(path: str | None) -> None:
    """Remove a file if it exists, ignoring missing-file errors."""
    if path is None:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


class IngestApp:
    """ASGI application implementing bounded streaming ingest with SQLite WAL deduplication."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._conn: sqlite3.Connection | None = None
        self._db_lock: asyncio.Lock | None = None
        self._in_flight_keys: set[str] = set()

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update database and spool directory paths prior to startup."""
        self.close()
        self.db_path = db_path
        self.spool_dir = spool_dir

    def _ensure_initialized(self) -> None:
        """Lazily create the spool directory and open the SQLite WAL database."""
        if self._db_lock is None:
            self._db_lock = asyncio.Lock()

        os.makedirs(self.spool_dir, exist_ok=True)
        db_parent = os.path.dirname(os.path.abspath(self.db_path))
        if db_parent:
            os.makedirs(db_parent, exist_ok=True)

        if self._conn is None:
            conn = sqlite3.connect(
                self.db_path,
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    spool_file TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            self._conn = conn

    def close(self) -> None:
        """Close the SQLite connection if open."""
        if self._conn is not None:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass
            self._conn = None

    async def _key_exists(self, key: str) -> bool:
        """Check whether an idempotency key has already been committed."""
        assert self._db_lock is not None
        assert self._conn is not None
        async with self._db_lock:
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    async def _commit_ingest(
        self,
        key: str,
        tmp_path: str,
        final_path: str,
        size_bytes: int,
    ) -> bool:
        """Atomically record the idempotency key and promote the spool file.

        Returns True on success, False if the key already exists (duplicate).
        """
        assert self._db_lock is not None
        assert self._conn is not None
        async with self._db_lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, os.path.basename(final_path), size_bytes, time.time()),
                )
                os.replace(tmp_path, final_path)
                self._conn.execute("COMMIT")
                return True
            except sqlite3.IntegrityError:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                return False
            except Exception:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]

        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return

        if scope_type != "http":
            return

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            self._ensure_initialized()
            await send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest" and method == "POST":
            await self._handle_ingest(scope, receive, send)
            return

        if path == "/api/v1/ingest":
            await send_json(send, 405, {"error": "Method Not Allowed"})
            return

        await send_json(send, 404, {"error": "Not Found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    self._ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Handle POST /api/v1/ingest with streaming, size cap, timeout, and dedup."""
        self._ensure_initialized()
        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

        idempotency_key = _get_header(headers, b"x-idempotency-key")
        if idempotency_key is None or not idempotency_key.strip():
            await send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"})
            return

        content_length_raw = _get_header(headers, b"content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw.strip())
            except ValueError:
                await send_json(send, 400, {"error": "Invalid Content-Length header"})
                return
            if content_length < 0:
                await send_json(send, 400, {"error": "Negative Content-Length header"})
                return
            if content_length > MAX_PAYLOAD_BYTES:
                await send_json(send, 413, {"error": "Payload Too Large"})
                return

        # Fast in-memory check for concurrent duplicate in-flight requests.
        if idempotency_key in self._in_flight_keys:
            await send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
            return

        self._in_flight_keys.add(idempotency_key)
        tmp_path: str | None = None
        fp = None
        committed = False

        try:
            if await self._key_exists(idempotency_key):
                await send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
                return

            deadline = time.monotonic() + INGEST_TIMEOUT_SECONDS
            unique_id = uuid.uuid4().hex
            tmp_path = os.path.join(self.spool_dir, f".tmp-{unique_id}")
            key_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
            final_path = os.path.join(self.spool_dir, f"{key_digest}-{unique_id}.spool")

            fp = open(tmp_path, "wb", buffering=65536)
            total_bytes = 0

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Ingestion deadline exceeded")

                try:
                    message = await asyncio.wait_for(receive(), timeout=remaining)
                except asyncio.TimeoutError as exc:
                    raise TimeoutError("Ingestion deadline exceeded") from exc

                msg_type = message.get("type")
                if msg_type == "http.disconnect":
                    # Client disconnected mid-stream: abort immediately without committing.
                    return

                if msg_type != "http.request":
                    continue

                chunk = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_PAYLOAD_BYTES:
                        fp.close()
                        fp = None
                        _safe_unlink(tmp_path)
                        tmp_path = None
                        await send_json(send, 413, {"error": "Payload Too Large"})
                        return
                    fp.write(chunk)

                if not message.get("more_body", False):
                    break

            fp.flush()
            os.fsync(fp.fileno())
            fp.close()
            fp = None

            if time.monotonic() > deadline:
                raise TimeoutError("Ingestion deadline exceeded")

            committed = await self._commit_ingest(
                key=idempotency_key,
                tmp_path=tmp_path,
                final_path=final_path,
                size_bytes=total_bytes,
            )
            if not committed:
                _safe_unlink(tmp_path)
                tmp_path = None
                await send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
                return

            tmp_path = None
            await send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idempotency_key,
                    "bytes": total_bytes,
                },
            )
        except TimeoutError:
            if fp is not None:
                fp.close()
                fp = None
            _safe_unlink(tmp_path)
            tmp_path = None
            await send_json(send, 408, {"error": "Request Timeout"})
        finally:
            if fp is not None:
                try:
                    fp.close()
                except OSError:
                    pass
            if not committed:
                _safe_unlink(tmp_path)
            self._in_flight_keys.discard(idempotency_key)


app = IngestApp()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup DB")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
        access_log=False,
    )


if __name__ == "__main__":
    main()
