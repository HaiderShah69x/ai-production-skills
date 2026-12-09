"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import uvicorn

MAX_BODY_BYTES: int = 10_485_760
INGEST_TIMEOUT_SECONDS: float = 5.0
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
DEFAULT_DB_PATH: str = "dedup.db"
DEFAULT_SPOOL_DIR: str = "./spool"

Scope = dict[str, Any]
Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

logger = logging.getLogger("streaming_ingest")


class ClientDisconnectedError(Exception):
    """Raised when the HTTP client disconnects before request completion."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds the maximum allowed size."""


@dataclass
class ServiceConfig:
    """Configuration for the streaming ingest service."""

    db_path: Path = Path(DEFAULT_DB_PATH)
    spool_dir: Path = Path(DEFAULT_SPOOL_DIR)
    max_body_bytes: int = MAX_BODY_BYTES
    ingest_timeout_seconds: float = INGEST_TIMEOUT_SECONDS


class IdempotencyStore:
    """SQLite WAL-backed store for persisting processed idempotency keys."""

    def __init__(self, db_path: Path) -> None:
        self._db_path: Path = db_path
        self._conn: sqlite3.Connection | None = None
        self._lock: asyncio.Lock = asyncio.Lock()

    def update_path(self, db_path: Path) -> None:
        """Update the database path prior to initialization."""
        self._db_path = db_path

    async def initialize(self) -> None:
        """Open the SQLite connection in WAL mode and ensure schema exists."""
        async with self._lock:
            if self._conn is not None:
                return
            await asyncio.to_thread(self._init_sync)

    def _init_sync(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self._db_path),
            timeout=30.0,
            check_same_thread=False,
        )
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
        logger.info("Initialized SQLite WAL store at %s", self._db_path)

    async def exists(self, key: str) -> bool:
        """Return True if the idempotency key has already been committed."""
        async with self._lock:
            return await asyncio.to_thread(self._exists_sync, key)

    def _exists_sync(self, key: str) -> bool:
        if self._conn is None:
            raise RuntimeError("IdempotencyStore is not initialized")
        cursor = self._conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (key,),
        )
        return cursor.fetchone() is not None

    async def commit(self, key: str) -> bool:
        """Persist an idempotency key. Returns False if a duplicate already exists."""
        async with self._lock:
            return await asyncio.to_thread(self._commit_sync, key)

    def _commit_sync(self, key: str) -> bool:
        if self._conn is None:
            raise RuntimeError("IdempotencyStore is not initialized")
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

    async def close(self) -> None:
        """Close the underlying SQLite connection."""
        async with self._lock:
            if self._conn is not None:
                await asyncio.to_thread(self._close_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


def _get_header(scope: Scope, name: bytes) -> str | None:
    """Extract a case-insensitive header value from an ASGI scope."""
    target = name.lower()
    for raw_key, raw_val in scope.get("headers", []):
        if raw_key.lower() == target:
            return raw_val.decode("latin-1")
    return None


def _parse_content_length(raw_value: str | None) -> int | None:
    """Parse a Content-Length header value, returning None if absent."""
    if raw_value is None:
        return None
    stripped = raw_value.strip()
    if not stripped:
        return None
    value = int(stripped)
    if value < 0:
        raise ValueError("Negative Content-Length")
    return value


async def _send_json(
    send: Send,
    status: int,
    payload: dict[str, Any],
) -> None:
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


def _write_and_sync_close(file_obj: Any) -> None:
    """Flush, fsync, and close an open file handle."""
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()


def _cleanup_file(file_obj: Any | None, *paths: Path) -> None:
    """Close an open file handle if needed and unlink any temporary/spool files."""
    if file_obj is not None and not file_obj.closed:
        try:
            file_obj.close()
        except OSError:
            logger.exception("Failed to close spool file during cleanup")
    for path in paths:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            logger.exception("Failed to remove partial spool file %s", path)


class IngestService:
    """ASGI application implementing the Streaming Ingest Service contract."""

    def __init__(self, config: ServiceConfig | None = None) -> None:
        self.config: ServiceConfig = config or ServiceConfig()
        self.store: IdempotencyStore = IdempotencyStore(self.config.db_path)
        self._in_flight: set[str] = set()
        self._init_lock: asyncio.Lock = asyncio.Lock()
        self._initialized: bool = False

    def configure(self, db_path: Path, spool_dir: Path) -> None:
        """Update service paths before startup."""
        self.config.db_path = db_path
        self.config.spool_dir = spool_dir
        self.store.update_path(db_path)

    async def startup(self) -> None:
        """Initialize the spool directory and SQLite WAL database."""
        async with self._init_lock:
            if self._initialized:
                return
            await asyncio.to_thread(
                self.config.spool_dir.mkdir,
                parents=True,
                exist_ok=True,
            )
            await self.store.initialize()
            self._initialized = True
            logger.info(
                "Service started (db=%s, spool_dir=%s)",
                self.config.db_path,
                self.config.spool_dir,
            )

    async def shutdown(self) -> None:
        """Cleanly close resources on ASGI shutdown."""
        await self.store.close()
        self._initialized = False
        logger.info("Service shut down")

    async def _ensure_initialized(self) -> None:
        """Lazily initialize the service if ASGI lifespan was not invoked."""
        if not self._initialized:
            await self.startup()

    async def __call__(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        """ASGI 3.0 entry point."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return

        if scope_type != "http":
            return

        await self._ensure_initialized()

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "method not allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "not found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await self.startup()
                except Exception as exc:
                    logger.exception("Lifespan startup failed")
                    await send(
                        {
                            "type": "lifespan.startup.failed",
                            "message": str(exc),
                        }
                    )
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await self.shutdown()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        """Handle POST /api/v1/ingest with streaming spooling and deduplication."""
        raw_key = _get_header(scope, b"x-idempotency-key")
        if raw_key is None or not raw_key.strip():
            await _send_json(send, 400, {"error": "missing or empty X-Idempotency-Key"})
            return
        idempotency_key = raw_key.strip()

        try:
            content_length = _parse_content_length(
                _get_header(scope, b"content-length")
            )
        except ValueError:
            await _send_json(send, 400, {"error": "invalid Content-Length"})
            return

        if content_length is not None and content_length > self.config.max_body_bytes:
            await _send_json(send, 413, {"error": "payload too large"})
            return

        if idempotency_key in self._in_flight:
            await _send_json(send, 409, {"error": "duplicate request in flight"})
            return

        self._in_flight.add(idempotency_key)
        part_path = self.config.spool_dir / f"{uuid.uuid4().hex}.part"
        final_path = self.config.spool_dir / f"{uuid.uuid4().hex}.spool"
        file_obj: Any | None = None
        committed = False

        try:
            async with asyncio.timeout(self.config.ingest_timeout_seconds):
                if await self.store.exists(idempotency_key):
                    await _send_json(send, 409, {"error": "duplicate idempotency key"})
                    return

                file_obj = await asyncio.to_thread(open, part_path, "wb")
                total_bytes = await self._stream_to_file(
                    receive=receive,
                    file_obj=file_obj,
                    max_bytes=self.config.max_body_bytes,
                )

                await asyncio.to_thread(_write_and_sync_close, file_obj)
                file_obj = None

                await asyncio.to_thread(os.replace, part_path, final_path)

                inserted = await self.store.commit(idempotency_key)
                if not inserted:
                    await asyncio.to_thread(_cleanup_file, None, final_path)
                    await _send_json(send, 409, {"error": "duplicate idempotency key"})
                    return

                committed = True
                await _send_json(
                    send,
                    200,
                    {"status": "ok", "bytes": total_bytes},
                )
        except PayloadTooLargeError:
            await asyncio.to_thread(_cleanup_file, file_obj, part_path, final_path)
            file_obj = None
            await self._safe_send_error(send, 413, "payload too large")
        except TimeoutError:
            await asyncio.to_thread(_cleanup_file, file_obj, part_path, final_path)
            file_obj = None
            await self._safe_send_error(send, 408, "request timeout")
        except (ClientDisconnectedError, asyncio.CancelledError):
            await asyncio.to_thread(_cleanup_file, file_obj, part_path, final_path)
            file_obj = None
            logger.info("Client disconnected during ingest for key=%s", idempotency_key)
        except Exception:
            await asyncio.to_thread(_cleanup_file, file_obj, part_path, final_path)
            file_obj = None
            logger.exception("Unexpected error during ingest for key=%s", idempotency_key)
            await self._safe_send_error(send, 500, "internal server error")
        finally:
            if not committed:
                await asyncio.to_thread(_cleanup_file, file_obj, part_path, final_path)
            self._in_flight.discard(idempotency_key)

    async def _stream_to_file(
        self,
        receive: Receive,
        file_obj: Any,
        max_bytes: int,
    ) -> int:
        """Stream ASGI request body chunks directly to disk within max_bytes."""
        total_bytes = 0
        while True:
            try:
                message = await receive()
            except (OSError, ConnectionError) as exc:
                raise ClientDisconnectedError from exc

            msg_type = message.get("type")
            if msg_type == "http.disconnect":
                raise ClientDisconnectedError

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise PayloadTooLargeError
                await asyncio.to_thread(file_obj.write, chunk)

            if not message.get("more_body", False):
                return total_bytes

    async def _safe_send_error(
        self,
        send: Send,
        status: int,
        message: str,
    ) -> None:
        """Send an error response, ignoring transport errors if client closed."""
        try:
            await _send_json(send, status, {"error": message})
        except (OSError, RuntimeError):
            logger.debug("Failed to send error status=%d; client likely closed", status)


app: IngestService = IngestService()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(
        description="Run the Streaming Ingest Service.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"Port to bind on {DEFAULT_HOST} (default: {DEFAULT_PORT})",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=Path(DEFAULT_DB_PATH),
        help=f"Path to SQLite deduplication database (default: {DEFAULT_DB_PATH})",
    )
    parser.add_argument(
        "--spool-dir",
        type=Path,
        default=Path(DEFAULT_SPOOL_DIR),
        help=f"Directory for spooled payloads (default: {DEFAULT_SPOOL_DIR})",
    )
    return parser.parse_args(argv)


def main() -> None:
    """Configure logging, apply CLI options, and start the Uvicorn ASGI server."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    args = parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="info",
        timeout_keep_alive=5,
    )


if __name__ == "__main__":
    main()
