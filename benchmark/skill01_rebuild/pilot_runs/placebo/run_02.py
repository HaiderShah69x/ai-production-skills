"""Standalone ASGI Streaming Ingest Service.

Implements the HTTP, persistence, and resource-bound contract defined in
``CONTRACT.md``:
- ``GET /health`` and ``GET /`` health probes returning HTTP 200.
- ``POST /api/v1/ingest`` with mandatory ``X-Idempotency-Key`` header.
- Streaming disk spooling with a strict 10 MiB (10,485,760 bytes) payload cap.
- 5.0-second total ingestion timeout (HTTP 408 on expiration).
- SQLite WAL-mode idempotency deduplication (HTTP 409 on duplicates).
- Immediate partial-file cleanup on disconnect, timeout, or oversized payload.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, MutableMapping, Optional, Sequence, Tuple

import uvicorn

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

MAX_PAYLOAD_BYTES: int = 10_485_760  # 10 MiB
INGEST_TIMEOUT_SECONDS: float = 5.0
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
DEFAULT_DB_PATH: str = "dedup.db"
DEFAULT_SPOOL_DIR: str = "./spool"

logger: logging.Logger = logging.getLogger("streaming_ingest")


def configure_logging(level: int = logging.INFO) -> None:
    """Configure structured logging for the ingest service."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


@dataclass
class ServiceConfig:
    """Runtime configuration for the streaming ingest service."""

    db_path: Path = Path(DEFAULT_DB_PATH)
    spool_dir: Path = Path(DEFAULT_SPOOL_DIR)
    max_payload_bytes: int = MAX_PAYLOAD_BYTES
    ingest_timeout_seconds: float = INGEST_TIMEOUT_SECONDS


@dataclass
class ServiceState:
    """Mutable runtime state shared across ASGI requests."""

    config: ServiceConfig
    db_conn: Optional[sqlite3.Connection] = None
    db_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    init_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    in_flight_keys: set[str] = field(default_factory=set)
    initialized: bool = False


class IdempotencyStore:
    """SQLite WAL-backed idempotency key store."""

    def __init__(self, conn: sqlite3.Connection, lock: asyncio.Lock) -> None:
        self._conn: sqlite3.Connection = conn
        self._lock: asyncio.Lock = lock

    @staticmethod
    def open_connection(db_path: Path) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL mode and durability."""
        if db_path.parent and str(db_path.parent) != ".":
            db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(db_path),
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
                created_at REAL NOT NULL,
                spool_path TEXT NOT NULL,
                size_bytes INTEGER NOT NULL
            );
            """
        )
        return conn

    async def exists(self, key: str) -> bool:
        """Return True if the idempotency key is already committed."""
        async with self._lock:
            cursor = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
                (key,),
            )
            return cursor.fetchone() is not None

    async def commit(self, key: str, spool_path: Path, size_bytes: int) -> bool:
        """Atomically record a completed ingestion key.

        Returns True if committed, False if the key already exists.
        """
        now = time.time()
        async with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE;")
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, created_at, spool_path, size_bytes)
                    VALUES (?, ?, ?, ?);
                    """,
                    (key, now, str(spool_path), size_bytes),
                )
                self._conn.execute("COMMIT;")
                return True
            except sqlite3.IntegrityError:
                self._conn.execute("ROLLBACK;")
                return False
            except sqlite3.Error:
                try:
                    self._conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise


async def send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send a JSON HTTP response over ASGI."""
    body: bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers: list[Tuple[bytes, bytes]] = [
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


def get_header(headers: Sequence[Tuple[bytes, bytes]], name: bytes) -> Optional[str]:
    """Extract and decode the first matching HTTP header (case-insensitive)."""
    target = name.lower()
    for raw_name, raw_value in headers:
        if raw_name.lower() == target:
            return raw_value.decode("utf-8", errors="replace")
    return None


def safe_unlink(path: Optional[Path]) -> None:
    """Remove a file if it exists, suppressing filesystem errors."""
    if path is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Failed to remove partial spool file %s: %s", path, exc)


async def ensure_initialized(state: ServiceState) -> IdempotencyStore:
    """Lazily initialize spool directory and SQLite WAL database."""
    if not state.initialized:
        async with state.init_lock:
            if not state.initialized:
                state.config.spool_dir.mkdir(parents=True, exist_ok=True)
                state.db_conn = IdempotencyStore.open_connection(state.config.db_path)
                state.initialized = True
                logger.info(
                    "Initialized ingest service (db=%s, spool_dir=%s)",
                    state.config.db_path,
                    state.config.spool_dir,
                )
    assert state.db_conn is not None
    return IdempotencyStore(state.db_conn, state.db_lock)


async def shutdown_state(state: ServiceState) -> None:
    """Release database resources on ASGI shutdown."""
    async with state.init_lock:
        if state.db_conn is not None:
            try:
                state.db_conn.close()
            except sqlite3.Error as exc:
                logger.warning("Error closing SQLite connection: %s", exc)
            state.db_conn = None
        state.initialized = False


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects before completing the request body."""


class PayloadTooLargeError(Exception):
    """Raised when the streamed payload exceeds the maximum allowed byte size."""


async def stream_to_spool(
    receive: Receive,
    spool_dir: Path,
    max_bytes: int,
    deadline: float,
) -> Tuple[Path, int]:
    """Stream incoming ASGI request body chunks to a temporary spool file.

    Returns ``(temp_path, total_bytes)`` on completion, or raises
    ``PayloadTooLargeError``, ``asyncio.TimeoutError``, or
    ``ClientDisconnectedError`` after cleaning up any partial file.
    """
    temp_path: Path = spool_dir / f".tmp-{uuid.uuid4().hex}"
    total_bytes: int = 0
    fp = open(temp_path, "wb")
    try:
        while True:
            remaining: float = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("Ingestion deadline exceeded")

            message: Message = await asyncio.wait_for(receive(), timeout=remaining)
            msg_type: str = message.get("type", "")

            if msg_type == "http.disconnect":
                raise ClientDisconnectedError("Client disconnected mid-stream")

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise PayloadTooLargeError(
                        f"Payload exceeds {max_bytes} bytes limit"
                    )
                fp.write(chunk)

            if not message.get("more_body", False):
                break

        fp.flush()
        os.fsync(fp.fileno())
        fp.close()
        return temp_path, total_bytes
    except BaseException:
        try:
            fp.close()
        except OSError:
            pass
        safe_unlink(temp_path)
        raise


async def handle_ingest(
    scope: Scope,
    receive: Receive,
    send: Send,
    state: ServiceState,
) -> None:
    """Handle ``POST /api/v1/ingest`` with streaming, timeout, and dedup."""
    deadline: float = time.monotonic() + state.config.ingest_timeout_seconds
    headers: Sequence[Tuple[bytes, bytes]] = scope.get("headers", ())

    raw_key: Optional[str] = get_header(headers, b"x-idempotency-key")
    if raw_key is None or not raw_key.strip():
        await send_json(
            send,
            400,
            {"error": "Missing or empty X-Idempotency-Key header"},
        )
        return
    idempotency_key: str = raw_key.strip()

    raw_cl: Optional[str] = get_header(headers, b"content-length")
    if raw_cl is not None:
        try:
            content_length: int = int(raw_cl)
        except ValueError:
            await send_json(send, 400, {"error": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await send_json(send, 400, {"error": "Negative Content-Length header"})
            return
        if content_length > state.config.max_payload_bytes:
            await send_json(
                send,
                413,
                {"error": "Payload Too Large"},
            )
            return

    store: IdempotencyStore = await ensure_initialized(state)

    # Reserve key against concurrent duplicates before streaming.
    async with state.db_lock:
        if idempotency_key in state.in_flight_keys:
            await send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return
        cursor = state.db_conn.execute(  # type: ignore[union-attr]
            "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;",
            (idempotency_key,),
        )
        if cursor.fetchone() is not None:
            await send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return
        state.in_flight_keys.add(idempotency_key)

    temp_path: Optional[Path] = None
    final_path: Optional[Path] = None
    try:
        temp_path, total_bytes = await stream_to_spool(
            receive=receive,
            spool_dir=state.config.spool_dir,
            max_bytes=state.config.max_payload_bytes,
            deadline=deadline,
        )

        if time.monotonic() > deadline:
            safe_unlink(temp_path)
            await send_json(send, 408, {"error": "Request Timeout"})
            return

        final_path = state.config.spool_dir / f"{uuid.uuid4().hex}.bin"
        os.replace(temp_path, final_path)
        temp_path = None

        committed: bool = await store.commit(
            key=idempotency_key,
            spool_path=final_path,
            size_bytes=total_bytes,
        )
        if not committed:
            safe_unlink(final_path)
            await send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return

        logger.info(
            "Ingested key=%s bytes=%d path=%s",
            idempotency_key,
            total_bytes,
            final_path.name,
        )
        await send_json(
            send,
            200,
            {
                "status": "ingested",
                "idempotency_key": idempotency_key,
                "bytes": total_bytes,
            },
        )
    except PayloadTooLargeError:
        safe_unlink(temp_path)
        safe_unlink(final_path)
        await send_json(send, 413, {"error": "Payload Too Large"})
    except asyncio.TimeoutError:
        safe_unlink(temp_path)
        safe_unlink(final_path)
        logger.warning("Ingestion timeout for key=%s", idempotency_key)
        await send_json(send, 408, {"error": "Request Timeout"})
    except (ClientDisconnectedError, asyncio.CancelledError):
        safe_unlink(temp_path)
        safe_unlink(final_path)
        logger.info("Client disconnected mid-stream for key=%s", idempotency_key)
    except Exception as exc:
        safe_unlink(temp_path)
        safe_unlink(final_path)
        logger.exception("Unexpected error during ingest for key=%s: %s", idempotency_key, exc)
        await send_json(send, 500, {"error": "Internal Server Error"})
    finally:
        state.in_flight_keys.discard(idempotency_key)


async def handle_lifespan(
    receive: Receive,
    send: Send,
    state: ServiceState,
) -> None:
    """Handle ASGI lifespan startup and shutdown events."""
    while True:
        message: Message = await receive()
        msg_type: str = message.get("type", "")
        if msg_type == "lifespan.startup":
            try:
                await ensure_initialized(state)
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                logger.exception("Startup failed: %s", exc)
                await send(
                    {
                        "type": "lifespan.startup.failed",
                        "message": str(exc),
                    }
                )
                return
        elif msg_type == "lifespan.shutdown":
            await shutdown_state(state)
            await send({"type": "lifespan.shutdown.complete"})
            return


def create_app(config: Optional[ServiceConfig] = None) -> Callable[[Scope, Receive, Send], Awaitable[None]]:
    """Create the standalone ASGI application instance."""
    resolved_config: ServiceConfig = config or ServiceConfig()
    state: ServiceState = ServiceState(config=resolved_config)

    async def asgi_app(scope: Scope, receive: Receive, send: Send) -> None:
        scope_type: str = scope["type"]
        if scope_type == "lifespan":
            await handle_lifespan(receive, send, state)
            return

        if scope_type != "http":
            return

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if path in ("/health", "/"):
            if method == "GET":
                await ensure_initialized(state)
                await send_json(send, 200, {"status": "ok"})
            else:
                await send_json(send, 405, {"error": "Method Not Allowed"})
            return

        if path == "/api/v1/ingest":
            if method == "POST":
                await handle_ingest(scope, receive, send, state)
            else:
                await send_json(send, 405, {"error": "Method Not Allowed"})
            return

        await send_json(send, 404, {"error": "Not Found"})

    return asgi_app


app = create_app()


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments for the standalone server."""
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
    """Entrypoint for running the streaming ingest service via CLI."""
    configure_logging()
    args = parse_args()
    config = ServiceConfig(
        db_path=args.db,
        spool_dir=args.spool_dir,
    )
    configured_app = create_app(config)
    logger.info(
        "Starting Streaming Ingest Service on %s:%d",
        DEFAULT_HOST,
        args.port,
    )
    uvicorn.run(
        configured_app,
        host=DEFAULT_HOST,
        port=args.port,
        log_level="info",
        timeout_keep_alive=5,
        access_log=False,
    )


if __name__ == "__main__":
    main()
