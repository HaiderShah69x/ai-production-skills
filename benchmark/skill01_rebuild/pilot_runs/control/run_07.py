"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import uvicorn

MAX_BODY_BYTES = 10_485_760  # 10 MiB
INGEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class ClientDisconnectedError(Exception):
    """Raised when the client disconnects mid-stream."""


class PayloadTooLargeError(Exception):
    """Raised when the request payload exceeds MAX_BODY_BYTES."""


class DuplicateKeyError(Exception):
    """Raised when the idempotency key already exists."""


async def send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    """Send a JSON HTTP response."""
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


def _unlink_quietly(path: Path | None) -> None:
    """Remove a file if it exists, ignoring missing-file errors."""
    if path is None:
        return
    try:
        path.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        pass


class IngestApp:
    """ASGI application implementing bounded streaming ingest with WAL deduplication."""

    def __init__(self, db_path: str | Path = "dedup.db", spool_dir: str | Path = "./spool") -> None:
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)
        self._conn: sqlite3.Connection | None = None
        self._db_lock = asyncio.Lock()
        self._in_flight_keys: set[str] = set()

    def configure(self, db_path: str | Path, spool_dir: str | Path) -> None:
        """Update database and spool directory paths before startup."""
        self.db_path = Path(db_path)
        self.spool_dir = Path(spool_dir)

    def initialize(self) -> None:
        """Create spool directory and initialize SQLite database in WAL mode."""
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        if self.db_path.parent and str(self.db_path.parent) != ".":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        if self._conn is None:
            conn = sqlite3.connect(
                str(self.db_path),
                check_same_thread=False,
                timeout=30.0,
                isolation_level=None,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    created_at REAL NOT NULL,
                    spool_file TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL
                );
                """
            )
            self._conn = conn

    def close(self) -> None:
        """Close the SQLite connection."""
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    def _key_exists_sync(self, key: str) -> bool:
        assert self._conn is not None
        cur = self._conn.execute("SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1;", (key,))
        return cur.fetchone() is not None

    def _insert_key_sync(self, key: str, spool_file: str, size_bytes: int) -> bool:
        """Insert key atomically; returns True if inserted, False on duplicate."""
        assert self._conn is not None
        try:
            self._conn.execute("BEGIN IMMEDIATE;")
            self._conn.execute(
                """
                INSERT INTO idempotency_keys (key, created_at, spool_file, size_bytes)
                VALUES (?, ?, ?, ?);
                """,
                (key, time.time(), spool_file, size_bytes),
            )
            self._conn.execute("COMMIT;")
            return True
        except sqlite3.IntegrityError:
            try:
                self._conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            return False
        except Exception:
            try:
                self._conn.execute("ROLLBACK;")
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

        if self._conn is None:
            self.initialize()

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/health", "/"):
            await send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await send_json(send, 404, {"error": "Not Found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    self.initialize()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        headers = scope.get("headers", [])
        idem_key: str | None = None
        content_lengths: list[int] = []

        for raw_name, raw_value in headers:
            name = raw_name.lower()
            if name == b"x-idempotency-key":
                try:
                    decoded = raw_value.decode("utf-8").strip()
                except UnicodeDecodeError:
                    await send_json(send, 400, {"error": "Invalid X-Idempotency-Key encoding"})
                    return
                idem_key = decoded
            elif name == b"content-length":
                try:
                    cl = int(raw_value.decode("ascii").strip())
                except (ValueError, UnicodeDecodeError):
                    await send_json(send, 400, {"error": "Invalid Content-Length"})
                    return
                if cl < 0:
                    await send_json(send, 400, {"error": "Negative Content-Length"})
                    return
                content_lengths.append(cl)

        if not idem_key:
            await send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"})
            return

        if len(set(content_lengths)) > 1:
            await send_json(send, 400, {"error": "Conflicting Content-Length headers"})
            return

        if content_lengths and content_lengths[0] > MAX_BODY_BYTES:
            await send_json(send, 413, {"error": "Payload Too Large"})
            return

        # Atomic check-and-reserve in single-threaded event loop before any await
        if idem_key in self._in_flight_keys:
            await send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
            return
        self._in_flight_keys.add(idem_key)

        part_path: Path | None = None
        final_path: Path | None = None
        file_obj = None
        committed = False

        try:
            async with asyncio.timeout(INGEST_TIMEOUT_SECONDS):
                async with self._db_lock:
                    if self._key_exists_sync(idem_key):
                        raise DuplicateKeyError()

                req_id = uuid.uuid4().hex
                part_path = self.spool_dir / f"{req_id}.part"
                final_path = self.spool_dir / f"{req_id}.bin"

                file_obj = open(part_path, "wb", buffering=65536)
                total_bytes = 0

                while True:
                    message = await receive()
                    msg_type = message["type"]
                    if msg_type == "http.disconnect":
                        raise ClientDisconnectedError()
                    if msg_type != "http.request":
                        continue

                    chunk = message.get("body", b"")
                    if chunk:
                        total_bytes += len(chunk)
                        if total_bytes > MAX_BODY_BYTES:
                            raise PayloadTooLargeError()
                        file_obj.write(chunk)

                    if not message.get("more_body", False):
                        break

                file_obj.flush()
                os.fsync(file_obj.fileno())
                file_obj.close()
                file_obj = None

                os.replace(part_path, final_path)
                part_path = None

                async with self._db_lock:
                    inserted = self._insert_key_sync(idem_key, final_path.name, total_bytes)
                    if not inserted:
                        raise DuplicateKeyError()

                committed = True
                await send_json(
                    send,
                    201,
                    {
                        "status": "ingested",
                        "idempotency_key": idem_key,
                        "bytes": total_bytes,
                        "spool_file": final_path.name,
                    },
                )

        except DuplicateKeyError:
            _unlink_quietly(final_path)
            await send_json(send, 409, {"error": "Duplicate X-Idempotency-Key"})
        except PayloadTooLargeError:
            await send_json(send, 413, {"error": "Payload Too Large"})
        except TimeoutError:
            await send_json(send, 408, {"error": "Request Timeout"})
        except ClientDisconnectedError:
            return
        finally:
            if file_obj is not None:
                try:
                    file_obj.close()
                except OSError:
                    pass
            if not committed:
                _unlink_quietly(part_path)
                _unlink_quietly(final_path)
            self._in_flight_keys.discard(idem_key)


app = IngestApp(
    db_path=os.environ.get("INGEST_DB_PATH", "dedup.db"),
    spool_dir=os.environ.get("INGEST_SPOOL_DIR", "./spool"),
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Path to spool directory")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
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
