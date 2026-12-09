"""Production-ready standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, MutableMapping, Sequence
from pathlib import Path
from typing import Any

MAX_PAYLOAD_BYTES: int = 10_485_760  # 10 MiB
INGEST_TIMEOUT_SECONDS: float = 5.0
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
DEFAULT_DB_PATH: str = "dedup.db"
DEFAULT_SPOOL_DIR: str = "./spool"

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("ingest_service")


class ClientDisconnectedError(Exception):
    """Raised when the HTTP client disconnects before request completion."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_PAYLOAD_BYTES."""


def _parse_headers(raw_headers: Iterable[tuple[bytes, bytes]]) -> dict[str, str]:
    """Decode ASGI raw byte header pairs into a lowercase-keyed dictionary."""
    headers: dict[str, str] = {}
    for name_bytes, value_bytes in raw_headers:
        name = name_bytes.decode("latin-1").lower()
        value = value_bytes.decode("latin-1")
        headers[name] = value
    return headers


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send an HTTP JSON response over the ASGI send channel."""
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
    await send(
        {
            "type": "http.response.body",
            "body": body,
            "more_body": False,
        }
    )


def _init_db(db_path: Path) -> sqlite3.Connection:
    """Initialize SQLite connection in WAL mode with idempotency table."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=5.0)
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
    return conn


def _cleanup_file(path: Path | None) -> None:
    """Best-effort removal of a partial or temporary spool file."""
    if path is None:
        return
    try:
        if path.exists():
            path.unlink()
    except OSError:
        logger.warning("Failed to remove partial spool file: %s", path, exc_info=True)


def _write_chunk_sync(file_obj: Any, chunk: bytes) -> None:
    """Write a byte chunk to an open binary file."""
    file_obj.write(chunk)


def _finalize_file_sync(file_obj: Any, temp_path: Path, final_path: Path) -> None:
    """Flush, fsync, close, and atomically rename the spool file."""
    try:
        file_obj.flush()
        os.fsync(file_obj.fileno())
    finally:
        file_obj.close()
    os.replace(temp_path, final_path)


class StreamingIngestService:
    """ASGI application implementing bounded streaming ingest and deduplication."""

    def __init__(self, db_path: Path, spool_dir: Path) -> None:
        self.db_path: Path = db_path
        self.spool_dir: Path = spool_dir
        self._conn: sqlite3.Connection | None = None
        self._in_flight_keys: set[str] = set()
        self._state_lock: asyncio.Lock = asyncio.Lock()
        self._db_lock: asyncio.Lock = asyncio.Lock()

    def configure(self, db_path: Path, spool_dir: Path) -> None:
        """Reconfigure database and spool paths before startup."""
        self.close()
        self.db_path = db_path
        self.spool_dir = spool_dir

    def _ensure_initialized(self) -> sqlite3.Connection:
        """Lazily initialize the spool directory and SQLite WAL connection."""
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        if self._conn is None:
            self._conn = _init_db(self.db_path)
            logger.info(
                "Initialized ingest service (db=%s, spool_dir=%s)",
                self.db_path,
                self.spool_dir,
            )
        return self._conn

    def close(self) -> None:
        """Close the SQLite database connection if open."""
        if self._conn is not None:
            try:
                self._conn.close()
            except sqlite3.Error:
                logger.warning("Error closing SQLite connection", exc_info=True)
            finally:
                self._conn = None

    def _key_exists_sync(self, key: str) -> bool:
        """Check whether an idempotency key is already committed in SQLite."""
        conn = self._ensure_initialized()
        cursor = conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (key,),
        )
        return cursor.fetchone() is not None

    def _insert_key_sync(self, key: str) -> bool:
        """Insert a committed idempotency key; return False on duplicate."""
        conn = self._ensure_initialized()
        try:
            conn.execute(
                "INSERT INTO idempotency_keys (key, created_at) VALUES (?, ?);",
                (key, time.time()),
            )
            conn.commit()
            return True
        except sqlite3.IntegrityError:
            conn.rollback()
            return False

    async def _try_reserve_key(self, key: str) -> bool:
        """Reserve key in-flight if not already active or committed."""
        async with self._state_lock:
            if key in self._in_flight_keys:
                return False
            async with self._db_lock:
                exists = await asyncio.to_thread(self._key_exists_sync, key)
            if exists:
                return False
            self._in_flight_keys.add(key)
            return True

    async def _release_key(self, key: str) -> None:
        """Release an in-flight idempotency key reservation."""
        async with self._state_lock:
            self._in_flight_keys.discard(key)

    async def _commit_key(self, key: str) -> bool:
        """Persist idempotency key to SQLite and release in-flight reservation."""
        try:
            async with self._db_lock:
                return await asyncio.to_thread(self._insert_key_sync, key)
        finally:
            await self._release_key(key)

    async def _stream_to_spool(
        self,
        receive: Receive,
        temp_path: Path,
        final_path: Path,
        deadline: float,
    ) -> int:
        """Stream request body chunks to disk within size and time bounds."""
        total_bytes = 0
        file_obj = await asyncio.to_thread(open, temp_path, "wb")
        closed = False
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Ingestion timeout exceeded")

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
                    await asyncio.to_thread(_write_chunk_sync, file_obj, chunk)

                if not message.get("more_body", False):
                    break

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Ingestion timeout exceeded before durability flush")

            await asyncio.wait_for(
                asyncio.to_thread(_finalize_file_sync, file_obj, temp_path, final_path),
                timeout=remaining,
            )
            closed = True
            return total_bytes
        finally:
            if not closed:
                try:
                    await asyncio.to_thread(file_obj.close)
                except OSError:
                    logger.warning("Failed to close temp spool file", exc_info=True)
                _cleanup_file(temp_path)

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Handle POST /api/v1/ingest with streaming, bounds, and deduplication."""
        deadline = time.monotonic() + INGEST_TIMEOUT_SECONDS
        headers = _parse_headers(scope.get("headers", []))

        idempotency_key = headers.get("x-idempotency-key", "").strip()
        if not idempotency_key:
            await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"})
            return

        content_length_raw = headers.get("content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await _send_json(send, 400, {"error": "Invalid Content-Length header"})
                return
            if content_length < 0:
                await _send_json(send, 400, {"error": "Negative Content-Length header"})
                return
            if content_length > MAX_PAYLOAD_BYTES:
                await _send_json(send, 413, {"error": "Payload Too Large"})
                return

        self._ensure_initialized()
        reserved = await self._try_reserve_key(idempotency_key)
        if not reserved:
            await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return

        unique_id = uuid.uuid4().hex
        temp_path = self.spool_dir / f".tmp_{unique_id}.part"
        final_path = self.spool_dir / f"{unique_id}.bin"
        spooled_completed = False

        try:
            total_bytes = await self._stream_to_spool(
                receive=receive,
                temp_path=temp_path,
                final_path=final_path,
                deadline=deadline,
            )
            spooled_completed = True

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Ingestion timeout exceeded before commit")

            committed = await asyncio.wait_for(
                self._commit_key(idempotency_key),
                timeout=remaining,
            )
            if not committed:
                _cleanup_file(final_path)
                await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
                return

            await _send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "bytes": total_bytes,
                    "idempotency_key": idempotency_key,
                },
            )
        except PayloadTooLargeError:
            _cleanup_file(temp_path)
            if spooled_completed:
                _cleanup_file(final_path)
            await self._release_key(idempotency_key)
            await _send_json(send, 413, {"error": "Payload Too Large"})
        except TimeoutError:
            _cleanup_file(temp_path)
            if spooled_completed:
                _cleanup_file(final_path)
            await self._release_key(idempotency_key)
            await _send_json(send, 408, {"error": "Request Timeout"})
        except ClientDisconnectedError:
            logger.info("Client disconnected mid-stream for key=%s", idempotency_key)
            _cleanup_file(temp_path)
            if spooled_completed:
                _cleanup_file(final_path)
            await self._release_key(idempotency_key)
        except asyncio.CancelledError:
            _cleanup_file(temp_path)
            if spooled_completed:
                _cleanup_file(final_path)
            await self._release_key(idempotency_key)
            raise
        except Exception:
            logger.exception("Unexpected error during ingest for key=%s", idempotency_key)
            _cleanup_file(temp_path)
            if spooled_completed:
                _cleanup_file(final_path)
            await self._release_key(idempotency_key)
            await _send_json(send, 500, {"error": "Internal Server Error"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(self._ensure_initialized)
                except Exception as exc:
                    logger.exception("Failed during lifespan startup")
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await asyncio.to_thread(self.close)
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI 3.0 entrypoint."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return

        if scope_type != "http":
            return

        method: str = scope.get("method", "").upper()
        path: str = scope.get("path", "")

        if method == "GET" and path in {"/health", "/"}:
            self._ensure_initialized()
            await _send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "Not Found"})


_service = StreamingIngestService(
    db_path=Path(DEFAULT_DB_PATH),
    spool_dir=Path(DEFAULT_SPOOL_DIR),
)
app: ASGIApp = _service


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI runtime arguments for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"TCP port to bind on {DEFAULT_HOST} (default: {DEFAULT_PORT})",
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
        help=f"Directory for spooled payload files (default: {DEFAULT_SPOOL_DIR})",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    """Configure the service from CLI arguments and start Uvicorn."""
    import uvicorn

    args = parse_args(argv)
    _service.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
