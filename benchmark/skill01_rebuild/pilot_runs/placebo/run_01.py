"""Standalone ASGI Streaming Ingest Service.

Implements the Streaming Ingest Service contract with:
- Streaming disk spooling under a strict 10 MiB (10,485,760 bytes) payload cap.
- 5.0-second total request ingestion and processing timeout.
- SQLite WAL-mode idempotency deduplication with concurrent conflict handling.
- Immediate partial-file cleanup on oversized payloads, timeouts, or disconnects.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, MutableMapping

import uvicorn

MAX_PAYLOAD_BYTES: int = 10_485_760
REQUEST_TIMEOUT_SECONDS: float = 5.0
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
DEFAULT_DB_PATH: str = "dedup.db"
DEFAULT_SPOOL_DIR: str = "./spool"

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("streaming_ingest")


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects before completing the request body."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_PAYLOAD_BYTES."""


class IngestService:
    """ASGI application implementing bounded streaming ingestion and deduplication."""

    def __init__(
        self,
        db_path: str = DEFAULT_DB_PATH,
        spool_dir: str = DEFAULT_SPOOL_DIR,
    ) -> None:
        """Initialize service configuration without performing blocking I/O."""
        self.db_path: Path = Path(db_path)
        self.spool_dir: Path = Path(spool_dir)
        self._db_lock: threading.Lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._in_flight_lock: asyncio.Lock | None = None
        self._in_flight_keys: set[str] = set()
        self._initialized: bool = False

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update database and spool directory paths prior to initialization."""
        self.close()
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)
        self._initialized = False

    def ensure_initialized(self) -> None:
        """Create spool directory and initialize SQLite WAL database if needed."""
        if self._initialized:
            return
        with self._db_lock:
            if self._initialized:
                return
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            if self.db_path.parent != Path("."):
                self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self.db_path),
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
                    created_at REAL NOT NULL,
                    bytes_written INTEGER NOT NULL
                );
                """
            )
            conn.commit()
            self._conn = conn
            self._initialized = True
            logger.info(
                "Initialized ingest service (db=%s, spool_dir=%s)",
                self.db_path,
                self.spool_dir,
            )

    def close(self) -> None:
        """Close the SQLite connection if open."""
        with self._db_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error as exc:
                    logger.warning("Error closing database connection: %s", exc)
                finally:
                    self._conn = None
            self._initialized = False

    def _get_in_flight_lock(self) -> asyncio.Lock:
        """Return the asyncio lock bound to the active event loop."""
        if self._in_flight_lock is None:
            self._in_flight_lock = asyncio.Lock()
        return self._in_flight_lock

    def _key_exists_in_db(self, key: str) -> bool:
        """Check whether an idempotency key is already committed in SQLite."""
        self.ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cur.fetchone() is not None

    def _commit_key_in_db(self, key: str, bytes_written: int) -> bool:
        """Persist an idempotency key in SQLite; return False on duplicate."""
        self.ensure_initialized()
        now = time.time()
        with self._db_lock:
            assert self._conn is not None
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, created_at, bytes_written)
                    VALUES (?, ?, ?);
                    """,
                    (key, now, bytes_written),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI 3.0 entrypoint."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(scope, receive, send)
            return
        if scope_type != "http":
            return

        self.ensure_initialized()
        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))

        if method == "GET" and path in ("/health", "/"):
            await self._send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await self._handle_ingest(scope, receive, send)
            return

        await self._send_json(send, 404, {"error": "not_found"})

    async def _handle_lifespan(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    self.ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    logger.exception("Lifespan startup failed: %s", exc)
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
    ) -> None:
        """Handle POST /api/v1/ingest with size, time, spool, and dedup guarantees."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + REQUEST_TIMEOUT_SECONDS
        headers = _parse_headers(scope.get("headers", []))

        idempotency_key = headers.get("x-idempotency-key", "").strip()
        if not idempotency_key:
            await self._send_json(
                send,
                400,
                {"error": "missing_idempotency_key"},
            )
            return

        content_length_raw = headers.get("content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await self._send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length < 0:
                await self._send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length > MAX_PAYLOAD_BYTES:
                logger.warning(
                    "Rejected oversized Content-Length=%d for key=%s",
                    content_length,
                    idempotency_key,
                )
                await self._send_json(send, 413, {"error": "payload_too_large"})
                return

        lock = self._get_in_flight_lock()
        async with lock:
            if idempotency_key in self._in_flight_keys or self._key_exists_in_db(
                idempotency_key
            ):
                logger.info("Duplicate request rejected (409) for key=%s", idempotency_key)
                await self._send_json(send, 409, {"error": "duplicate_idempotency_key"})
                return
            self._in_flight_keys.add(idempotency_key)

        temp_path = self.spool_dir / f".tmp-{uuid.uuid4().hex}"
        final_path = self.spool_dir / f"{uuid.uuid4().hex}.bin"
        bytes_written = 0
        committed = False

        try:
            bytes_written = await self._stream_to_spool(receive, temp_path, deadline)

            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError("Request deadline exceeded before commit")

            os.replace(temp_path, final_path)
            committed = self._commit_key_in_db(idempotency_key, bytes_written)
            if not committed:
                _safe_unlink(final_path)
                logger.info("Concurrent duplicate commit (409) for key=%s", idempotency_key)
                await self._send_json(send, 409, {"error": "duplicate_idempotency_key"})
                return

            logger.info(
                "Ingested payload (key=%s, bytes=%d, path=%s)",
                idempotency_key,
                bytes_written,
                final_path.name,
            )
            await self._send_json(
                send,
                200,
                {
                    "status": "ok",
                    "idempotency_key": idempotency_key,
                    "bytes_written": bytes_written,
                },
            )
        except PayloadTooLargeError:
            _safe_unlink(temp_path)
            _safe_unlink(final_path)
            logger.warning("Stream exceeded 10 MiB cap for key=%s", idempotency_key)
            await self._send_json(send, 413, {"error": "payload_too_large"})
        except asyncio.TimeoutError:
            _safe_unlink(temp_path)
            _safe_unlink(final_path)
            logger.warning("Request timed out after 5.0s for key=%s", idempotency_key)
            await self._send_json(send, 408, {"error": "request_timeout"})
        except ClientDisconnectedError:
            _safe_unlink(temp_path)
            _safe_unlink(final_path)
            logger.info("Client disconnected mid-stream for key=%s", idempotency_key)
        except Exception as exc:
            _safe_unlink(temp_path)
            _safe_unlink(final_path)
            logger.exception("Unexpected error during ingest for key=%s: %s", idempotency_key, exc)
            await self._send_json(send, 500, {"error": "internal_server_error"})
        finally:
            if not committed:
                _safe_unlink(temp_path)
            async with lock:
                self._in_flight_keys.discard(idempotency_key)

    async def _stream_to_spool(
        self,
        receive: Receive,
        temp_path: Path,
        deadline: float,
    ) -> int:
        """Stream request body chunks to a temporary spool file within time and size bounds."""
        loop = asyncio.get_running_loop()
        total_bytes = 0

        with open(temp_path, "wb") as spool_file:
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise asyncio.TimeoutError("Request body ingestion timed out")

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
                        raise PayloadTooLargeError("Streamed payload exceeds 10 MiB limit")
                    spool_file.write(chunk)

                if not message.get("more_body", False):
                    break

            spool_file.flush()
            os.fsync(spool_file.fileno())

        return total_bytes

    async def _send_json(
        self,
        send: Send,
        status: int,
        payload: dict[str, Any],
    ) -> None:
        """Send a JSON HTTP response."""
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
        ]
        try:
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
        except Exception as exc:
            logger.debug("Failed sending response (status=%d): %s", status, exc)


def _parse_headers(raw_headers: list[tuple[bytes, bytes]]) -> dict[str, str]:
    """Decode ASGI header pairs into a lowercase string dictionary."""
    parsed: dict[str, str] = {}
    for name_bytes, value_bytes in raw_headers:
        name = name_bytes.decode("latin-1").lower()
        value = value_bytes.decode("latin-1")
        parsed[name] = value
    return parsed


def _safe_unlink(path: Path) -> None:
    """Remove a file if it exists, ignoring FileNotFoundError."""
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Failed to remove partial spool file %s: %s", path, exc)


app = IngestService(
    db_path=os.environ.get("INGEST_DB_PATH", DEFAULT_DB_PATH),
    spool_dir=os.environ.get("INGEST_SPOOL_DIR", DEFAULT_SPOOL_DIR),
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help="TCP port to bind on 127.0.0.1 (default: 8000)",
    )
    parser.add_argument(
        "--db",
        type=str,
        default=DEFAULT_DB_PATH,
        help="Path to SQLite deduplication database (default: dedup.db)",
    )
    parser.add_argument(
        "--spool-dir",
        type=str,
        default=DEFAULT_SPOOL_DIR,
        help="Directory for spooled payload files (default: ./spool)",
    )
    return parser.parse_args(argv)


def main() -> None:
    """Configure and run the Uvicorn ASGI server."""
    args = parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    app.ensure_initialized()
    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="info",
        timeout_keep_alive=5,
    )


if __name__ == "__main__":
    main()
