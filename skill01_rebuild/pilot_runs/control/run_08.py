"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any
import uuid

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10 MiB (10,485,760 bytes)
REQUEST_TIMEOUT_SECONDS = 5.0


class _ClientDisconnected(Exception):
    """Raised when the client disconnects mid-stream."""


class _PayloadTooLarge(Exception):
    """Raised when the streamed payload exceeds MAX_BODY_BYTES."""


class _DuplicateKey(Exception):
    """Raised when an idempotency key already exists."""


def _flush_and_close(fh: Any) -> None:
    """Flush, fsync, and close a binary file handle."""
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()


def _unlink_if_exists(path: Path) -> None:
    """Remove a file if it exists, ignoring missing-file errors."""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


class IngestService:
    """Manages SQLite WAL deduplication and disk spooling state."""

    def __init__(
        self,
        db_path: str | Path = "dedup.db",
        spool_dir: str | Path = "./spool",
    ) -> None:
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)
        self._db_lock = threading.Lock()
        self._init_lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None
        self._in_flight: set[str] = set()

    def configure(self, db_path: str | Path, spool_dir: str | Path) -> None:
        """Update database and spool directory paths before initialization."""
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)

    async def ensure_initialized(self) -> None:
        """Lazily initialize the spool directory and SQLite WAL database."""
        if self._conn is not None:
            return
        async with self._init_lock:
            if self._conn is not None:
                return
            await asyncio.to_thread(self._init_sync)

    def _init_sync(self) -> None:
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        if self.db_path.parent != Path(""):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._db_lock:
            conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.commit()
            self._conn = conn

    async def close(self) -> None:
        """Close the SQLite database connection."""
        await asyncio.to_thread(self._close_sync)

    def _close_sync(self) -> None:
        with self._db_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def key_exists(self, key: str) -> bool:
        """Return True if the idempotency key is already committed."""
        return await asyncio.to_thread(self._key_exists_sync, key)

    def _key_exists_sync(self, key: str) -> bool:
        with self._db_lock:
            if self._conn is None:
                return False
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cur.fetchone() is not None

    async def commit_key(self, key: str) -> bool:
        """Atomically insert an idempotency key; return False on conflict."""
        return await asyncio.to_thread(self._commit_key_sync, key)

    def _commit_key_sync(self, key: str) -> bool:
        with self._db_lock:
            if self._conn is None:
                raise RuntimeError("Database not initialized")
            try:
                self._conn.execute(
                    "INSERT INTO idempotency_keys (key, created_at) VALUES (?, ?);",
                    (key, time.time()),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False


service = IngestService()


def _extract_header(headers: list[tuple[bytes, bytes]], target: bytes) -> str | None:
    """Return the decoded value of the first matching HTTP header, if present."""
    for name, value in headers:
        if name.lower() == target:
            return value.decode("latin-1")
    return None


async def _send_json(send: Any, status: int, payload: dict[str, Any]) -> None:
    """Send an ASGI JSON HTTP response."""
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


async def _handle_lifespan(receive: Any, send: Any) -> None:
    """Handle ASGI lifespan startup and shutdown events."""
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await service.ensure_initialized()
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await service.close()
            await send({"type": "lifespan.shutdown.complete"})
            return


async def _handle_ingest(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """Handle POST /api/v1/ingest with streaming spooling, bounds, and dedup."""
    await service.ensure_initialized()

    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
    raw_key = _extract_header(headers, b"x-idempotency-key")
    if raw_key is None or not raw_key.strip():
        await _send_json(send, 400, {"error": "missing_idempotency_key"})
        return
    idempotency_key = raw_key.strip()

    raw_length = _extract_header(headers, b"content-length")
    if raw_length is not None:
        try:
            content_length = int(raw_length.strip())
        except ValueError:
            await _send_json(send, 400, {"error": "invalid_content_length"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"error": "invalid_content_length"})
            return
        if content_length > MAX_BODY_BYTES:
            await _send_json(send, 413, {"error": "payload_too_large"})
            return

    if idempotency_key in service._in_flight or await service.key_exists(idempotency_key):
        await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
        return
    if idempotency_key in service._in_flight:
        await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
        return

    service._in_flight.add(idempotency_key)
    spool_path = service.spool_dir / f"{uuid.uuid4().hex}.spool"
    fh: Any = None
    committed = False
    total_bytes = 0

    try:
        async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
            fh = await asyncio.to_thread(open, spool_path, "wb")
            while True:
                message = await receive()
                msg_type = message.get("type")
                if msg_type == "http.disconnect":
                    raise _ClientDisconnected()
                if msg_type == "http.request":
                    chunk: bytes = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_BODY_BYTES:
                            raise _PayloadTooLarge()
                        await asyncio.to_thread(fh.write, chunk)
                    if not message.get("more_body", False):
                        break

            await asyncio.to_thread(_flush_and_close, fh)
            fh = None

            if not await service.commit_key(idempotency_key):
                raise _DuplicateKey()
            committed = True
    except _ClientDisconnected:
        return
    except _PayloadTooLarge:
        await _send_json(send, 413, {"error": "payload_too_large"})
        return
    except _DuplicateKey:
        await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
        return
    except TimeoutError:
        await _send_json(send, 408, {"error": "request_timeout"})
        return
    finally:
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass
        if not committed:
            _unlink_if_exists(spool_path)
        service._in_flight.discard(idempotency_key)

    await _send_json(
        send,
        200,
        {"status": "ok", "idempotency_key": idempotency_key, "bytes": total_bytes},
    )


async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI 3.0 application entrypoint."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(receive, send)
        return
    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if method == "GET" and path in ("/health", "/"):
        await service.ensure_initialized()
        await _send_json(send, 200, {"status": "ok"})
        return

    if path != "/api/v1/ingest":
        await _send_json(send, 404, {"error": "not_found"})
        return

    if method != "POST":
        await _send_json(send, 405, {"error": "method_not_allowed"})
        return

    await _handle_ingest(scope, receive, send)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path (default: dedup.db)")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory (default: ./spool)")
    return parser.parse_args()


if __name__ == "__main__":
    import uvicorn

    args = _parse_args()
    service.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
