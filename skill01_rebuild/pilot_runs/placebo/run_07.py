"""Standalone ASGI Streaming Ingest Service.

Implements the Streaming Ingest Service contract with bounded payload size,
streaming disk spooling, strict 5.0-second request timeout, SQLite WAL-mode
idempotency deduplication, and automatic cleanup on client disconnect or error.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Awaitable, Callable, MutableMapping, Optional
import uuid

import uvicorn

MAX_PAYLOAD_BYTES: int = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
INGEST_TIMEOUT_SECONDS: float = 5.0
SQLITE_BUSY_TIMEOUT_MS: int = 5000

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

logger = logging.getLogger("streaming_ingest")


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_PAYLOAD_BYTES."""


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects before request completion."""


class DuplicateIdempotencyKeyError(Exception):
    """Raised when an idempotency key has already been committed."""


def configure_logging(level: int = logging.INFO) -> None:
    """Configure structured logging for the ingest service."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


def init_database(db_path: Path) -> None:
    """Initialize the SQLite idempotency database in WAL mode.

    Args:
        db_path: Filesystem path to the SQLite database file.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=INGEST_TIMEOUT_SECONDS)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                spool_path TEXT NOT NULL,
                size_bytes INTEGER NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


def _check_key_exists_sync(db_path: Path, key: str) -> bool:
    """Check synchronously whether an idempotency key is already committed."""
    conn = sqlite3.connect(str(db_path), timeout=INGEST_TIMEOUT_SECONDS)
    try:
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        cursor = conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (key,),
        )
        return cursor.fetchone() is not None
    finally:
        conn.close()


def _commit_key_sync(
    db_path: Path,
    key: str,
    spool_path: str,
    size_bytes: int,
) -> None:
    """Persist an idempotency key and spool metadata atomically.

    Raises:
        DuplicateIdempotencyKeyError: If the key already exists in the table.
    """
    conn = sqlite3.connect(
        str(db_path),
        timeout=INGEST_TIMEOUT_SECONDS,
        isolation_level=None,
    )
    try:
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, created_at, spool_path, size_bytes)
                VALUES (?, ?, ?, ?);
                """,
                (key, time.time(), spool_path, size_bytes),
            )
            conn.execute("COMMIT;")
        except sqlite3.IntegrityError as exc:
            conn.execute("ROLLBACK;")
            raise DuplicateIdempotencyKeyError(key) from exc
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()


def _unlink_quietly(path: Optional[Path]) -> None:
    """Remove a file if it exists, suppressing filesystem errors."""
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Failed to remove partial spool file %s: %s", path, exc)


def _extract_header(scope: Scope, target_name: bytes) -> Optional[str]:
    """Extract and decode the first matching HTTP header from an ASGI scope."""
    for raw_name, raw_value in scope.get("headers", ()):
        if raw_name.lower() == target_name:
            return raw_value.decode("latin-1")
    return None


async def send_json_response(
    send: Send,
    status: int,
    payload: dict[str, Any],
) -> None:
    """Send an ASGI HTTP JSON response."""
    body = json.dumps(payload).encode("utf-8")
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


class StreamingIngestApp:
    """ASGI application implementing the Streaming Ingest Service contract."""

    def __init__(
        self,
        db_path: Path = Path("dedup.db"),
        spool_dir: Path = Path("./spool"),
    ) -> None:
        """Initialize the ASGI application with database and spool paths."""
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._db_lock = asyncio.Lock()
        self._initialized = False

    def configure(self, db_path: Path, spool_dir: Path) -> None:
        """Update runtime paths prior to server startup."""
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._initialized = False

    def ensure_initialized(self) -> None:
        """Ensure spool directory and SQLite WAL database are initialized."""
        if self._initialized:
            return
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        init_database(self.db_path)
        self._initialized = True
        logger.info(
            "Initialized service db=%s spool_dir=%s",
            self.db_path,
            self.spool_dir,
        )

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

        self.ensure_initialized()
        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await send_json_response(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await self._handle_ingest(scope, receive, send)
            return

        if path == "/api/v1/ingest":
            await send_json_response(send, 405, {"error": "Method not allowed"})
            return

        await send_json_response(send, 404, {"error": "Not found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    self.ensure_initialized()
                except Exception as exc:
                    logger.exception("Startup initialization failed: %s", exc)
                    await send(
                        {
                            "type": "lifespan.startup.failed",
                            "message": str(exc),
                        }
                    )
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _is_key_committed(self, key: str) -> bool:
        """Check whether an idempotency key is already recorded."""
        async with self._db_lock:
            return await asyncio.to_thread(
                _check_key_exists_sync,
                self.db_path,
                key,
            )

    async def _commit_key(
        self,
        key: str,
        spool_path: Path,
        size_bytes: int,
    ) -> None:
        """Commit an idempotency key to SQLite under the DB lock."""
        async with self._db_lock:
            await asyncio.to_thread(
                _commit_key_sync,
                self.db_path,
                key,
                str(spool_path),
                size_bytes,
            )

    async def _stream_to_spool(
        self,
        receive: Receive,
        temp_path: Path,
        deadline: float,
    ) -> int:
        """Stream request body chunks to a spool file within size and time bounds.

        Args:
            receive: ASGI receive callable.
            temp_path: Temporary spool file path inside spool_dir.
            deadline: Monotonic event-loop deadline for the request.

        Returns:
            Total number of bytes written.

        Raises:
            PayloadTooLargeError: If cumulative bytes exceed MAX_PAYLOAD_BYTES.
            ClientDisconnectedError: If the client disconnects mid-stream.
            asyncio.TimeoutError: If the deadline is exceeded.
        """
        loop = asyncio.get_running_loop()
        total_bytes = 0
        file_obj = open(temp_path, "wb")
        try:
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise asyncio.TimeoutError("Request ingestion timed out")

                message = await asyncio.wait_for(receive(), timeout=remaining)
                msg_type = message.get("type")

                if msg_type == "http.disconnect":
                    raise ClientDisconnectedError("Client disconnected mid-stream")

                if msg_type != "http.request":
                    continue

                chunk: bytes = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_PAYLOAD_BYTES:
                        raise PayloadTooLargeError("Payload exceeds 10 MiB limit")
                    await asyncio.to_thread(file_obj.write, chunk)

                if not message.get("more_body", False):
                    break

            await asyncio.to_thread(file_obj.flush)
            await asyncio.to_thread(os.fsync, file_obj.fileno())
            return total_bytes
        finally:
            await asyncio.to_thread(file_obj.close)

    async def _handle_ingest(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        """Handle POST /api/v1/ingest with streaming spooling and deduplication."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + INGEST_TIMEOUT_SECONDS

        raw_key = _extract_header(scope, b"x-idempotency-key")
        if raw_key is None or not raw_key.strip():
            await send_json_response(
                send,
                400,
                {"error": "Missing or empty X-Idempotency-Key header"},
            )
            return
        idempotency_key = raw_key.strip()

        raw_length = _extract_header(scope, b"content-length")
        if raw_length is not None:
            try:
                content_length = int(raw_length.strip())
            except ValueError:
                await send_json_response(
                    send,
                    400,
                    {"error": "Invalid Content-Length header"},
                )
                return
            if content_length < 0:
                await send_json_response(
                    send,
                    400,
                    {"error": "Negative Content-Length header"},
                )
                return
            if content_length > MAX_PAYLOAD_BYTES:
                await send_json_response(
                    send,
                    413,
                    {"error": "Payload Too Large"},
                )
                return

        try:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError("Request timed out before ingestion")
            already_exists = await asyncio.wait_for(
                self._is_key_committed(idempotency_key),
                timeout=remaining,
            )
            if already_exists:
                await send_json_response(
                    send,
                    409,
                    {"error": "Duplicate X-Idempotency-Key"},
                )
                return
        except asyncio.TimeoutError:
            await send_json_response(send, 408, {"error": "Request Timeout"})
            return

        file_id = uuid.uuid4().hex
        temp_path = self.spool_dir / f".tmp_{file_id}.bin"
        final_path = self.spool_dir / f"{file_id}.bin"
        committed = False

        try:
            size_bytes = await self._stream_to_spool(receive, temp_path, deadline)

            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError("Request timed out before commit")

            await asyncio.wait_for(
                asyncio.to_thread(os.replace, temp_path, final_path),
                timeout=remaining,
            )

            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError("Request timed out during commit")

            await asyncio.wait_for(
                self._commit_key(idempotency_key, final_path, size_bytes),
                timeout=remaining,
            )
            committed = True

            logger.info(
                "Ingested key=%s size_bytes=%d spool_path=%s",
                idempotency_key,
                size_bytes,
                final_path.name,
            )
            await send_json_response(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idempotency_key,
                    "size_bytes": size_bytes,
                },
            )
        except PayloadTooLargeError:
            logger.warning("Rejected oversized payload for key=%s", idempotency_key)
            await send_json_response(send, 413, {"error": "Payload Too Large"})
        except ClientDisconnectedError:
            logger.info("Client disconnected mid-stream for key=%s", idempotency_key)
        except asyncio.TimeoutError:
            logger.warning("Ingestion timed out for key=%s", idempotency_key)
            await send_json_response(send, 408, {"error": "Request Timeout"})
        except DuplicateIdempotencyKeyError:
            logger.info("Concurrent duplicate rejected for key=%s", idempotency_key)
            await send_json_response(
                send,
                409,
                {"error": "Duplicate X-Idempotency-Key"},
            )
        except asyncio.CancelledError:
            logger.info("Request cancelled for key=%s", idempotency_key)
            raise
        except Exception as exc:
            logger.exception("Unexpected ingest error for key=%s: %s", idempotency_key, exc)
            await send_json_response(send, 500, {"error": "Internal Server Error"})
        finally:
            if not committed:
                _unlink_quietly(temp_path)
                _unlink_quietly(final_path)


app = StreamingIngestApp()


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    """Parse command-line arguments for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="TCP port to bind on 127.0.0.1 (default: 8000)",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=Path("dedup.db"),
        help="Path to SQLite deduplication database (default: dedup.db)",
    )
    parser.add_argument(
        "--spool-dir",
        type=Path,
        default=Path("./spool"),
        help="Directory for spooled payload files (default: ./spool)",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> None:
    """CLI entry point to run the ASGI Streaming Ingest Service."""
    configure_logging()
    args = parse_args(argv)
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    app.ensure_initialized()
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="info",
        access_log=False,
    )


if __name__ == "__main__":
    main()
