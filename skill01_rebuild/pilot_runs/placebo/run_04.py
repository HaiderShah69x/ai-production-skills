"""Standalone ASGI Streaming Ingest Service.

Implements the Streaming Ingest Service contract with bounded payload size,
streaming disk spooling, strict ingestion timeouts, SQLite WAL idempotency
deduplication, and client disconnect cleanup.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Awaitable, Callable, MutableMapping
from dataclasses import dataclass, field
import json
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any
import uuid

import uvicorn

MAX_PAYLOAD_BYTES: int = 10_485_760
INGEST_TIMEOUT_SECONDS: float = 5.0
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
    """Raised when the client disconnects before request completion."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_PAYLOAD_BYTES."""


class DuplicateKeyError(Exception):
    """Raised when an idempotency key has already been seen or is in flight."""


@dataclass
class ServiceConfig:
    """Runtime configuration for the streaming ingest service."""

    db_path: Path = Path(DEFAULT_DB_PATH)
    spool_dir: Path = Path(DEFAULT_SPOOL_DIR)


@dataclass
class ServiceState:
    """Mutable runtime state shared across ASGI requests."""

    config: ServiceConfig
    db_lock: threading.Lock = field(default_factory=threading.Lock)
    db_conn: sqlite3.Connection | None = None
    in_flight_keys: set[str] = field(default_factory=set)
    initialized: bool = False


def _init_storage(state: ServiceState) -> None:
    """Initialize the spool directory and SQLite WAL database."""
    if state.initialized and state.db_conn is not None:
        return

    with state.db_lock:
        if state.initialized and state.db_conn is not None:
            return

        state.config.spool_dir.mkdir(parents=True, exist_ok=True)
        db_parent = state.config.db_path.parent
        if str(db_parent) not in ("", "."):
            db_parent.mkdir(parents=True, exist_ok=True)

        conn = sqlite3.connect(
            str(state.config.db_path),
            check_same_thread=False,
            timeout=30.0,
            isolation_level=None,
        )
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                idempotency_key TEXT PRIMARY KEY,
                spool_file TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        state.db_conn = conn
        state.initialized = True
        logger.info(
            "Storage initialized: db=%s spool_dir=%s",
            state.config.db_path,
            state.config.spool_dir,
        )


def _close_storage(state: ServiceState) -> None:
    """Close the SQLite connection during shutdown."""
    with state.db_lock:
        if state.db_conn is not None:
            state.db_conn.close()
            state.db_conn = None
        state.initialized = False


def _check_key_exists(state: ServiceState, key: str) -> bool:
    """Return True if the idempotency key is already persisted in SQLite."""
    _init_storage(state)
    with state.db_lock:
        assert state.db_conn is not None
        cursor = state.db_conn.execute(
            "SELECT 1 FROM idempotency_keys WHERE idempotency_key = ? LIMIT 1;",
            (key,),
        )
        return cursor.fetchone() is not None


def _commit_key(
    state: ServiceState,
    key: str,
    spool_file: str,
    size_bytes: int,
) -> None:
    """Persist the idempotency key and spool metadata in SQLite."""
    _init_storage(state)
    with state.db_lock:
        assert state.db_conn is not None
        try:
            state.db_conn.execute("BEGIN IMMEDIATE;")
            state.db_conn.execute(
                """
                INSERT INTO idempotency_keys (
                    idempotency_key,
                    spool_file,
                    size_bytes,
                    created_at
                )
                VALUES (?, ?, ?, ?);
                """,
                (key, spool_file, size_bytes, time.time()),
            )
            state.db_conn.execute("COMMIT;")
        except sqlite3.IntegrityError as exc:
            state.db_conn.execute("ROLLBACK;")
            raise DuplicateKeyError("Duplicate idempotency key") from exc
        except Exception:
            state.db_conn.execute("ROLLBACK;")
            raise


def _parse_headers(scope: Scope) -> dict[str, str]:
    """Decode ASGI raw byte headers into a lowercase-keyed dictionary."""
    headers: dict[str, str] = {}
    for raw_name, raw_value in scope.get("headers", []):
        name = raw_name.decode("latin-1").lower()
        value = raw_value.decode("latin-1")
        headers[name] = value
    return headers


async def _send_json(
    send: Send,
    status_code: int,
    payload: dict[str, Any],
) -> None:
    """Send a JSON HTTP response over ASGI."""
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


def _write_chunk_sync(file_obj: Any, chunk: bytes) -> None:
    """Write a payload chunk to an open binary file."""
    file_obj.write(chunk)


def _finalize_file_sync(
    file_obj: Any,
    temp_path: Path,
    final_path: Path,
) -> None:
    """Flush, fsync, close, and atomically rename the spooled file."""
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()
    os.replace(temp_path, final_path)


def _cleanup_file_sync(file_obj: Any | None, path: Path | None) -> None:
    """Close and remove a temporary or partial spool file if it exists."""
    if file_obj is not None and not file_obj.closed:
        try:
            file_obj.close()
        except OSError:
            pass
    if path is not None:
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("Failed to remove partial spool file %s: %s", path, exc)


async def _handle_ingest(
    scope: Scope,
    receive: Receive,
    send: Send,
    state: ServiceState,
) -> None:
    """Handle POST /api/v1/ingest with streaming, timeout, and dedup."""
    headers = _parse_headers(scope)
    idempotency_key = headers.get("x-idempotency-key", "").strip()
    if not idempotency_key:
        await _send_json(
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
            await _send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"error": "Negative Content-Length header"})
            return
        if content_length > MAX_PAYLOAD_BYTES:
            await _send_json(
                send,
                413,
                {"error": "Payload Too Large"},
            )
            return

    if idempotency_key in state.in_flight_keys:
        await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
        return

    state.in_flight_keys.add(idempotency_key)
    temp_path: Path | None = None
    final_path: Path | None = None
    committed = False

    try:
        already_exists = await asyncio.to_thread(
            _check_key_exists,
            state,
            idempotency_key,
        )
        if already_exists:
            await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return

        request_id = uuid.uuid4().hex
        temp_path = state.config.spool_dir / f".tmp_{request_id}.spool"
        final_path = state.config.spool_dir / f"{request_id}.spool"

        async with asyncio.timeout(INGEST_TIMEOUT_SECONDS):
            file_obj = await asyncio.to_thread(open, temp_path, "wb")
            total_bytes = 0
            try:
                while True:
                    message = await receive()
                    msg_type = message.get("type")

                    if msg_type == "http.disconnect":
                        raise ClientDisconnectedError("Client disconnected mid-stream")

                    if msg_type != "http.request":
                        continue

                    chunk: bytes = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_PAYLOAD_BYTES:
                            raise PayloadTooLargeError(
                                "Streamed payload exceeds 10 MiB"
                            )
                        await asyncio.to_thread(_write_chunk_sync, file_obj, chunk)

                    if not message.get("more_body", False):
                        break

                await asyncio.to_thread(
                    _finalize_file_sync,
                    file_obj,
                    temp_path,
                    final_path,
                )
            except Exception:
                await asyncio.to_thread(_cleanup_file_sync, file_obj, temp_path)
                raise

            await asyncio.to_thread(
                _commit_key,
                state,
                idempotency_key,
                final_path.name,
                total_bytes,
            )
            committed = True

        logger.info(
            "Ingest succeeded: key=%s bytes=%d spool=%s",
            idempotency_key,
            total_bytes,
            final_path.name,
        )
        await _send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "size_bytes": total_bytes,
            },
        )

    except PayloadTooLargeError:
        logger.warning("Payload rejected (>10 MiB): key=%s", idempotency_key)
        await _send_json(send, 413, {"error": "Payload Too Large"})
    except DuplicateKeyError:
        logger.info("Duplicate key conflict on commit: key=%s", idempotency_key)
        await _send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
    except TimeoutError:
        logger.warning("Ingest timeout (>%.1fs): key=%s", INGEST_TIMEOUT_SECONDS, idempotency_key)
        await _send_json(send, 408, {"error": "Request Timeout"})
    except ClientDisconnectedError:
        logger.info("Client disconnected mid-stream: key=%s", idempotency_key)
    except Exception as exc:
        logger.exception("Unhandled error during ingest: %s", exc)
        await _send_json(send, 500, {"error": "Internal Server Error"})
    finally:
        state.in_flight_keys.discard(idempotency_key)
        if not committed:
            if temp_path is not None:
                await asyncio.to_thread(_cleanup_file_sync, None, temp_path)
            if final_path is not None:
                await asyncio.to_thread(_cleanup_file_sync, None, final_path)


async def _handle_lifespan(
    receive: Receive,
    send: Send,
    state: ServiceState,
) -> None:
    """Handle ASGI lifespan startup and shutdown events."""
    while True:
        message = await receive()
        msg_type = message.get("type")
        if msg_type == "lifespan.startup":
            try:
                await asyncio.to_thread(_init_storage, state)
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                logger.exception("Lifespan startup failed: %s", exc)
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await asyncio.to_thread(_close_storage, state)
            await send({"type": "lifespan.shutdown.complete"})
            return


def create_app(config: ServiceConfig | None = None) -> Callable[[Scope, Receive, Send], Awaitable[None]]:
    """Create the ASGI application bound to the provided ServiceConfig."""
    state = ServiceState(config=config or ServiceConfig())

    async def asgi_app(scope: Scope, receive: Receive, send: Send) -> None:
        """Top-level ASGI entrypoint."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await _handle_lifespan(receive, send, state)
            return

        if scope_type != "http":
            return

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if method == "GET" and path in ("/", "/health"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if method == "POST" and path == "/api/v1/ingest":
            await _handle_ingest(scope, receive, send, state)
            return

        if path == "/api/v1/ingest":
            await _send_json(send, 405, {"error": "Method Not Allowed"})
            return

        await _send_json(send, 404, {"error": "Not Found"})

    return asgi_app


app: Callable[[Scope, Receive, Send], Awaitable[None]] = create_app()


def _parse_args() -> argparse.Namespace:
    """Parse CLI arguments for standalone server execution."""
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
    return parser.parse_args()


def main() -> None:
    """Run the Streaming Ingest Service with Uvicorn."""
    global app
    args = _parse_args()
    config = ServiceConfig(db_path=args.db, spool_dir=args.spool_dir)
    app = create_app(config)
    uvicorn.run(
        app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="warning",
        access_log=False,
    )


if __name__ == "__main__":
    main()
