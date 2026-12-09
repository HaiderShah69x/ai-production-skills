"""Standalone ASGI Streaming Ingest Service.

Implements the Streaming Ingest Service contract with strict payload size caps,
streaming disk spooling, 5-second request timeouts, SQLite WAL-mode idempotency
deduplication, and client disconnect cleanup.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Awaitable, Callable, MutableMapping, Optional
import uuid

import uvicorn

MAX_BODY_BYTES: int = 10_485_760  # 10 MiB
REQUEST_TIMEOUT_SECONDS: float = 5.0
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
DEFAULT_DB_PATH: str = "dedup.db"
DEFAULT_SPOOL_DIR: str = "./spool"

Scope = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[MutableMapping[str, Any]]]
Send = Callable[[MutableMapping[str, Any]], Awaitable[None]]

logger = logging.getLogger("ingest_service")


class ClientDisconnectedError(Exception):
    """Raised when the HTTP client disconnects before request completion."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_BODY_BYTES."""


class DuplicateKeyError(Exception):
    """Raised when an idempotency key has already been committed."""


class IngestConfig:
    """Runtime configuration and shared persistence state for the ingest service."""

    def __init__(
        self,
        db_path: Path = Path(DEFAULT_DB_PATH),
        spool_dir: Path = Path(DEFAULT_SPOOL_DIR),
    ) -> None:
        self.db_path: Path = db_path
        self.spool_dir: Path = spool_dir
        self._db_lock: threading.Lock = threading.Lock()
        self._conn: Optional[sqlite3.Connection] = None
        self._initialized: bool = False

    def configure(self, db_path: Path, spool_dir: Path) -> None:
        """Update database and spool directory paths and reset initialization state."""
        with self._db_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    logger.exception("Failed to close existing SQLite connection")
                self._conn = None
            self.db_path = db_path
            self.spool_dir = spool_dir
            self._initialized = False

    def ensure_initialized(self) -> None:
        """Initialize the spool directory and SQLite WAL database if not ready."""
        if self._initialized:
            return
        with self._db_lock:
            if self._initialized:
                return
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            if self.db_path.parent:
                self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self.db_path),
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
                    created_at REAL NOT NULL
                );
                """
            )
            self._conn = conn
            self._initialized = True
            logger.info(
                "Initialized ingest service (db=%s, spool_dir=%s)",
                self.db_path,
                self.spool_dir,
            )

    def key_exists(self, idempotency_key: str) -> bool:
        """Return True if the idempotency key is already recorded."""
        self.ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            cursor = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (idempotency_key,),
            )
            return cursor.fetchone() is not None

    def commit_key(self, idempotency_key: str) -> None:
        """Atomically record an idempotency key, raising DuplicateKeyError on conflict."""
        self.ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            try:
                self._conn.execute("BEGIN IMMEDIATE;")
                self._conn.execute(
                    "INSERT INTO idempotency_keys (key, created_at) VALUES (?, ?);",
                    (idempotency_key, time.time()),
                )
                self._conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                try:
                    self._conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise DuplicateKeyError("Duplicate idempotency key") from exc
            except Exception:
                try:
                    self._conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise

    def close(self) -> None:
        """Close the underlying SQLite connection cleanly."""
        with self._db_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    logger.exception("Error closing SQLite connection")
                finally:
                    self._conn = None
                    self._initialized = False


_STATE = IngestConfig()


def _extract_headers(scope: Scope) -> dict[str, str]:
    """Decode ASGI headers into a lowercase-keyed dictionary."""
    headers: dict[str, str] = {}
    for raw_name, raw_value in scope.get("headers", []):
        name = raw_name.decode("latin-1").lower()
        value = raw_value.decode("latin-1")
        headers[name] = value
    return headers


async def _send_json_response(
    send: Send,
    status_code: int,
    payload: dict[str, Any],
) -> None:
    """Send an ASGI JSON HTTP response."""
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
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


def _unlink_quietly(path: Optional[Path]) -> None:
    """Remove a file if it exists, suppressing filesystem errors."""
    if path is None:
        return
    try:
        if path.exists():
            path.unlink()
    except OSError:
        logger.warning("Failed to remove temporary spool file: %s", path)


def _write_and_flush(file_obj: Any, data: bytes) -> None:
    """Write a chunk to an open file object."""
    file_obj.write(data)


def _finalize_file(file_obj: Any, tmp_path: Path, final_path: Path) -> None:
    """Flush, fsync, close, and atomically rename the spool file."""
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()
    os.replace(tmp_path, final_path)


async def _stream_to_spool(
    receive: Receive,
    tmp_path: Path,
    deadline: float,
) -> int:
    """Stream request body chunks to a temporary spool file within time and size bounds."""
    total_bytes = 0
    file_obj = open(tmp_path, "wb")
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("Request ingestion deadline exceeded")

            message = await asyncio.wait_for(receive(), timeout=remaining)
            msg_type = message.get("type")

            if msg_type == "http.disconnect":
                raise ClientDisconnectedError("Client disconnected mid-stream")

            if msg_type == "http.request":
                chunk: bytes = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_BODY_BYTES:
                        raise PayloadTooLargeError("Payload exceeds 10 MiB limit")
                    await asyncio.to_thread(_write_and_flush, file_obj, chunk)

                if not message.get("more_body", False):
                    break

        file_obj.flush()
        os.fsync(file_obj.fileno())
        file_obj.close()
        return total_bytes
    except BaseException:
        try:
            if not file_obj.closed:
                file_obj.close()
        except OSError:
            pass
        raise


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    """Handle POST /api/v1/ingest requests."""
    deadline = time.monotonic() + REQUEST_TIMEOUT_SECONDS
    headers = _extract_headers(scope)

    idempotency_key = headers.get("x-idempotency-key", "").strip()
    if not idempotency_key:
        await _send_json_response(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
        )
        return

    content_length_raw = headers.get("content-length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw)
        except ValueError:
            await _send_json_response(
                send,
                400,
                {"error": "Invalid Content-Length header"},
            )
            return
        if content_length < 0:
            await _send_json_response(
                send,
                400,
                {"error": "Negative Content-Length header"},
            )
            return
        if content_length > MAX_BODY_BYTES:
            await _send_json_response(
                send,
                413,
                {"error": "Payload Too Large"},
            )
            return

    already_exists = await asyncio.to_thread(_STATE.key_exists, idempotency_key)
    if already_exists:
        await _send_json_response(
            send,
            409,
            {"error": "Duplicate X-Idempotency-Key"},
        )
        return

    _STATE.ensure_initialized()
    spool_id = uuid.uuid4().hex
    tmp_path = _STATE.spool_dir / f".tmp-{spool_id}"
    final_path = _STATE.spool_dir / f"{spool_id}.dat"
    committed = False

    try:
        total_bytes = await _stream_to_spool(receive, tmp_path, deadline)

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError("Request deadline exceeded before commit")

        await asyncio.wait_for(
            asyncio.to_thread(_STATE.commit_key, idempotency_key),
            timeout=remaining,
        )
        os.replace(tmp_path, final_path)
        committed = True

        await _send_json_response(
            send,
            200,
            {"status": "ingested", "bytes": total_bytes},
        )
    except ClientDisconnectedError:
        logger.info("Client disconnected mid-stream; cleaned up spool file")
        _unlink_quietly(tmp_path)
    except PayloadTooLargeError:
        _unlink_quietly(tmp_path)
        await _send_json_response(send, 413, {"error": "Payload Too Large"})
    except DuplicateKeyError:
        _unlink_quietly(tmp_path)
        await _send_json_response(send, 409, {"error": "Duplicate X-Idempotency-Key"})
    except asyncio.TimeoutError:
        _unlink_quietly(tmp_path)
        await _send_json_response(send, 408, {"error": "Request Timeout"})
    except Exception:
        logger.exception("Unhandled error during ingestion")
        _unlink_quietly(tmp_path)
        if committed:
            _unlink_quietly(final_path)
        await _send_json_response(send, 500, {"error": "Internal Server Error"})
    finally:
        if not committed:
            _unlink_quietly(tmp_path)


async def _handle_lifespan(scope: Scope, receive: Receive, send: Send) -> None:
    """Handle ASGI lifespan startup and shutdown events."""
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                _STATE.ensure_initialized()
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                logger.exception("Lifespan startup failed")
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            _STATE.close()
            await send({"type": "lifespan.shutdown.complete"})
            return


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """Top-level ASGI application entry point."""
    scope_type = scope.get("type")
    if scope_type == "lifespan":
        await _handle_lifespan(scope, receive, send)
        return

    if scope_type != "http":
        return

    method: str = scope.get("method", "GET").upper()
    path: str = scope.get("path", "/")

    if method == "GET" and path in ("/", "/health"):
        await _send_json_response(send, 200, {"status": "ok"})
        return

    if method == "POST" and path == "/api/v1/ingest":
        await _handle_ingest(scope, receive, send)
        return

    if path == "/api/v1/ingest":
        await _send_json_response(send, 405, {"error": "Method Not Allowed"})
        return

    await _send_json_response(send, 404, {"error": "Not Found"})


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    """Parse command-line arguments for the standalone server."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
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
    """Configure logging, initialize runtime paths, and start Uvicorn."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    args = _parse_args()
    _STATE.configure(db_path=args.db, spool_dir=args.spool_dir)
    _STATE.ensure_initialized()

    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
