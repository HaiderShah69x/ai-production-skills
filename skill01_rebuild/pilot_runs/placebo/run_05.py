"""Standalone ASGI Streaming Ingest Service.

Implements the Streaming Ingest Service contract with strict payload size bounds,
bounded-memory disk spooling, request timeout enforcement, SQLite WAL-mode
idempotency deduplication, and client-disconnect cleanup.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Awaitable, Callable, Iterable, MutableMapping, Sequence
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import sqlite3
import sys
import threading
import time
from typing import Any, Final
import uuid

MAX_PAYLOAD_BYTES: Final[int] = 10_485_760  # 10 MiB
REQUEST_TIMEOUT_SECONDS: Final[float] = 5.0
DEFAULT_HOST: Final[str] = "127.0.0.1"
DEFAULT_PORT: Final[int] = 8000
DEFAULT_DB_PATH: Final[str] = "dedup.db"
DEFAULT_SPOOL_DIR: Final[str] = "./spool"
SQLITE_BUSY_TIMEOUT_MS: Final[int] = 5000

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]


def _configure_logging() -> logging.Logger:
    """Configure structured logging for the service."""
    configured_logger = logging.getLogger("streaming_ingest")
    if not configured_logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        formatter = logging.Formatter(
            fmt="%(asctime)s %(levelname)s [%(name)s] %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S%z",
        )
        handler.setFormatter(formatter)
        configured_logger.addHandler(handler)
        configured_logger.setLevel(logging.INFO)
        configured_logger.propagate = False
    return configured_logger


logger: logging.Logger = _configure_logging()


class PayloadTooLargeError(Exception):
    """Raised when the incoming payload exceeds MAX_PAYLOAD_BYTES."""


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects before request completion."""


@dataclass(slots=True)
class IngestConfig:
    """Runtime configuration for the Streaming Ingest Service."""

    db_path: Path = Path(DEFAULT_DB_PATH)
    spool_dir: Path = Path(DEFAULT_SPOOL_DIR)
    max_payload_bytes: int = MAX_PAYLOAD_BYTES
    request_timeout_seconds: float = REQUEST_TIMEOUT_SECONDS


class DedupStore:
    """Thread-safe SQLite WAL-mode store for idempotency keys."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    @property
    def db_path(self) -> Path:
        """Return the configured database path."""
        return self._db_path

    def reconfigure(self, db_path: Path) -> None:
        """Update the database path and reset any open connection."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self._db_path = db_path

    def _get_connection_locked(self) -> sqlite3.Connection:
        """Return an initialized SQLite connection (caller must hold self._lock)."""
        if self._conn is None:
            if self._db_path.parent and str(self._db_path.parent) != ".":
                self._db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self._db_path),
                timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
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
            self._conn = conn
        return self._conn

    def ensure_initialized(self) -> None:
        """Ensure the SQLite database and schema are initialized in WAL mode."""
        with self._lock:
            self._get_connection_locked()

    def exists(self, key: str) -> bool:
        """Return True if the idempotency key has already been committed."""
        with self._lock:
            conn = self._get_connection_locked()
            cursor = conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cursor.fetchone() is not None

    def commit_key_and_spool(
        self,
        key: str,
        tmp_path: Path,
        final_path: Path,
        size_bytes: int,
    ) -> bool:
        """Atomically record the idempotency key and promote the spool file.

        Returns True on success, or False if the key already exists (duplicate).
        """
        with self._lock:
            conn = self._get_connection_locked()
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_path, size_bytes, created_at)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, str(final_path), size_bytes, time.time()),
                )
                tmp_path.replace(final_path)
                conn.execute("COMMIT;")
                return True
            except sqlite3.IntegrityError:
                conn.execute("ROLLBACK;")
                return False
            except BaseException:
                conn.execute("ROLLBACK;")
                raise

    def close(self) -> None:
        """Close the underlying SQLite connection if open."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None


def _get_header(headers: Iterable[tuple[bytes, bytes]], name: bytes) -> str | None:
    """Extract and decode the first matching HTTP header (case-insensitive)."""
    target = name.lower()
    for raw_key, raw_value in headers:
        if raw_key.lower() == target:
            return raw_value.decode("latin-1")
    return None


def _safe_unlink(path: Path | None) -> None:
    """Best-effort removal of a temporary or partial spool file."""
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Failed to remove partial spool file %s: %s", path, exc)


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send a JSON HTTP response."""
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


def _remaining_time(deadline: float) -> float:
    """Compute remaining seconds until deadline, raising TimeoutError if expired."""
    remaining = deadline - time.monotonic()
    if remaining <= 0.0:
        raise asyncio.TimeoutError("Request deadline exceeded")
    return remaining


class StreamingIngestApp:
    """ASGI 3.0 application implementing the Streaming Ingest Service."""

    def __init__(self, config: IngestConfig | None = None) -> None:
        self._config: IngestConfig = config or IngestConfig()
        self._store: DedupStore = DedupStore(self._config.db_path)

    def configure(self, db_path: Path, spool_dir: Path) -> None:
        """Reconfigure database and spool directory paths."""
        self._config.db_path = db_path
        self._config.spool_dir = spool_dir
        self._store.reconfigure(db_path)

    async def _ensure_ready(self) -> None:
        """Lazily initialize spool directory and SQLite WAL database."""
        await asyncio.to_thread(self._init_storage_sync)

    def _init_storage_sync(self) -> None:
        """Synchronously create spool directory and initialize SQLite store."""
        self._config.spool_dir.mkdir(parents=True, exist_ok=True)
        self._store.ensure_initialized()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI 3.0 entry point."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type == "http":
            await self._handle_http(scope, receive, send)
            return
        raise NotImplementedError(f"Unsupported ASGI scope type: {scope_type!r}")

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await self._ensure_ready()
                except Exception as exc:
                    logger.exception("Startup initialization failed: %s", exc)
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await asyncio.to_thread(self._store.close)
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_http(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Route incoming HTTP requests."""
        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await self._ensure_ready()
            await _send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await self._handle_ingest(scope, receive, send)
            return

        if path == "/api/v1/ingest":
            await _send_json(send, 405, {"error": "method_not_allowed"})
            return

        await _send_json(send, 404, {"error": "not_found"})

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Handle POST /api/v1/ingest with streaming, bounds, timeout, and dedup."""
        deadline = time.monotonic() + self._config.request_timeout_seconds
        headers: Iterable[tuple[bytes, bytes]] = scope.get("headers", ())

        idempotency_key = _get_header(headers, b"x-idempotency-key")
        if idempotency_key is None or not idempotency_key.strip():
            await _send_json(send, 400, {"error": "missing_idempotency_key"})
            return

        content_length_raw = _get_header(headers, b"content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await _send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length < 0:
                await _send_json(send, 400, {"error": "invalid_content_length"})
                return
            if content_length > self._config.max_payload_bytes:
                await _send_json(send, 413, {"error": "payload_too_large"})
                return

        request_id = uuid.uuid4().hex
        tmp_path: Path | None = None
        final_path = self._config.spool_dir / f"{request_id}.bin"
        committed = False

        try:
            await asyncio.wait_for(
                self._ensure_ready(),
                timeout=_remaining_time(deadline),
            )

            already_exists = await asyncio.wait_for(
                asyncio.to_thread(self._store.exists, idempotency_key),
                timeout=_remaining_time(deadline),
            )
            if already_exists:
                await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
                return

            tmp_path = self._config.spool_dir / f".tmp-{request_id}.part"
            total_bytes = await self._stream_to_spool(receive, tmp_path, deadline)

            committed = await asyncio.wait_for(
                asyncio.to_thread(
                    self._store.commit_key_and_spool,
                    idempotency_key,
                    tmp_path,
                    final_path,
                    total_bytes,
                ),
                timeout=_remaining_time(deadline),
            )
            if not committed:
                await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
                return

            await _send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idempotency_key,
                    "bytes": total_bytes,
                },
            )
        except PayloadTooLargeError:
            await _send_json(send, 413, {"error": "payload_too_large"})
        except (asyncio.TimeoutError, TimeoutError):
            logger.warning("Request timed out for key=%s", idempotency_key)
            await _send_json(send, 408, {"error": "request_timeout"})
        except ClientDisconnectedError:
            logger.info("Client disconnected mid-stream for key=%s", idempotency_key)
        except Exception as exc:
            logger.exception("Unhandled error during ingest for key=%s: %s", idempotency_key, exc)
            await _send_json(send, 500, {"error": "internal_server_error"})
        finally:
            if not committed:
                _safe_unlink(tmp_path)

    async def _stream_to_spool(
        self,
        receive: Receive,
        tmp_path: Path,
        deadline: float,
    ) -> int:
        """Stream request body chunks to a temporary spool file under size and time caps."""
        total_bytes = 0
        max_bytes = self._config.max_payload_bytes
        file_obj = open(tmp_path, "wb")
        try:
            while True:
                message = await asyncio.wait_for(
                    receive(),
                    timeout=_remaining_time(deadline),
                )
                msg_type = message.get("type")
                if msg_type == "http.disconnect":
                    raise ClientDisconnectedError("Client disconnected during body stream")
                if msg_type != "http.request":
                    continue

                chunk: bytes = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > max_bytes:
                        raise PayloadTooLargeError("Streamed payload exceeded limit")
                    file_obj.write(chunk)

                if not message.get("more_body", False):
                    break

            await asyncio.wait_for(
                asyncio.to_thread(self._flush_and_fsync, file_obj),
                timeout=_remaining_time(deadline),
            )
            return total_bytes
        finally:
            file_obj.close()

    @staticmethod
    def _flush_and_fsync(file_obj: Any) -> None:
        """Flush Python buffers and fsync the file descriptor to disk."""
        import os

        file_obj.flush()
        os.fsync(file_obj.fileno())


app: StreamingIngestApp = StreamingIngestApp()


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"Port to listen on (default: {DEFAULT_PORT})",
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


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entry point to run the ASGI server with uvicorn."""
    import uvicorn

    args = _parse_args(argv)
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    logger.info(
        "Starting Streaming Ingest Service on %s:%d (db=%s, spool_dir=%s)",
        DEFAULT_HOST,
        args.port,
        args.db,
        args.spool_dir,
    )
    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="warning",
        access_log=False,
    )


if __name__ == "__main__":
    main()
