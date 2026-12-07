"""Standalone ASGI Streaming Ingest Service (skill01_rebuild).

Exposes ``app`` at module top-level and provides a CLI entrypoint supporting:
  --port <int>        (default: 8000)
  --db <path>         (default: dedup.db)
  --spool-dir <path>  (default: ./spool)
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import uvicorn

MAX_PAYLOAD_BYTES = 10_485_760  # 10 MiB
REQUEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


def _json_response_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    body = _json_response_bytes(payload)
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


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


class StreamingIngestApp:
    """Pure ASGI application for bounded, idempotent streaming ingestion."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        spool_dir: str | Path | None = None,
    ) -> None:
        self._db_path = Path(db_path or os.environ.get("DEDUP_DB", "dedup.db"))
        self._spool_dir = Path(spool_dir or os.environ.get("SPOOL_DIR", "./spool"))
        self._db_lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._in_flight: set[str] = set()
        self._in_flight_lock = asyncio.Lock()
        self._initialized = False

    def configure(self, db_path: str | Path, spool_dir: str | Path) -> None:
        """Reconfigure database and spool directory paths before startup."""
        with self._db_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self._db_path = Path(db_path)
            self._spool_dir = Path(spool_dir)
            self._initialized = False

    def _ensure_initialized(self) -> None:
        if self._initialized and self._conn is not None:
            return
        with self._db_lock:
            if self._initialized and self._conn is not None:
                return
            self._spool_dir.mkdir(parents=True, exist_ok=True)
            if self._db_path.parent:
                self._db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self._db_path),
                timeout=5.0,
                check_same_thread=False,
            )
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    key TEXT PRIMARY KEY,
                    spool_file TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.commit()
            self._conn = conn
            self._initialized = True

    def close(self) -> None:
        with self._db_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self._initialized = False

    def _key_exists(self, key: str) -> bool:
        self._ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    def _commit_key(self, key: str, spool_file: str, size_bytes: int) -> bool:
        """Attempt to insert the idempotency key. Returns False on duplicate."""
        self._ensure_initialized()
        with self._db_lock:
            assert self._conn is not None
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, spool_file, size_bytes, time.time()),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method: str = scope.get("method", "GET").upper()
        path: str = scope.get("path", "/")

        if path in ("/health", "/"):
            if method in ("GET", "HEAD"):
                await _send_json(send, 200, {"status": "ok"})
            else:
                await _send_json(send, 405, {"error": "Method not allowed"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await _send_json(send, 405, {"error": "Method not allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await _send_json(send, 404, {"error": "Not found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    self._ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + REQUEST_TIMEOUT_SECONDS
        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

        # 1. Validate X-Idempotency-Key
        idem_key = _get_header(headers, b"x-idempotency-key")
        if idem_key is None or not idem_key.strip():
            await _send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"})
            return

        # 2. Validate Content-Length if present before allocating any spool resources
        raw_cl = _get_header(headers, b"content-length")
        if raw_cl is not None:
            try:
                content_length = int(raw_cl.strip())
            except ValueError:
                await _send_json(send, 400, {"error": "Invalid Content-Length"})
                return
            if content_length < 0:
                await _send_json(send, 400, {"error": "Invalid Content-Length"})
                return
            if content_length > MAX_PAYLOAD_BYTES:
                await _send_json(send, 413, {"error": "Payload Too Large"})
                return

        self._ensure_initialized()

        # 3. Fast-path deduplication & in-flight claim
        async with self._in_flight_lock:
            if idem_key in self._in_flight or self._key_exists(idem_key):
                await _send_json(send, 409, {"error": "Conflict: duplicate idempotency key"})
                return
            self._in_flight.add(idem_key)

        temp_path: str | None = None
        temp_file = None
        committed = False
        total_bytes = 0

        try:
            # Open temporary spool file inside spool_dir; never buffer payload in RAM.
            fd, temp_path = tempfile.mkstemp(
                prefix=".tmp_",
                suffix=".spool",
                dir=str(self._spool_dir),
            )
            temp_file = os.fdopen(fd, "wb")

            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise asyncio.TimeoutError()

                message = await asyncio.wait_for(receive(), timeout=remaining)
                msg_type = message["type"]

                if msg_type == "http.disconnect":
                    # Client disconnected mid-stream: abort and clean up in finally.
                    return

                if msg_type != "http.request":
                    continue

                chunk: bytes = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_PAYLOAD_BYTES:
                        temp_file.close()
                        temp_file = None
                        self._cleanup_temp(temp_path)
                        temp_path = None
                        await _send_json(send, 413, {"error": "Payload Too Large"})
                        return
                    temp_file.write(chunk)

                if not message.get("more_body", False):
                    break

            # Check remaining time before fsync + DB commit
            if loop.time() > deadline:
                raise asyncio.TimeoutError()

            temp_file.flush()
            os.fsync(temp_file.fileno())
            temp_file.close()
            temp_file = None

            final_name = f"{uuid.uuid4().hex}.spool"
            final_path = self._spool_dir / final_name
            os.replace(temp_path, final_path)
            temp_path = str(final_path)

            if not self._commit_key(idem_key, final_name, total_bytes):
                # Concurrent duplicate won the race; remove our spool file.
                self._cleanup_temp(temp_path)
                temp_path = None
                await _send_json(send, 409, {"error": "Conflict: duplicate idempotency key"})
                return

            committed = True
            await _send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idem_key,
                    "bytes": total_bytes,
                    "spool_file": final_name,
                },
            )

        except asyncio.TimeoutError:
            if temp_file is not None:
                temp_file.close()
                temp_file = None
            self._cleanup_temp(temp_path)
            temp_path = None
            await _send_json(send, 408, {"error": "Request Timeout"})
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            # Client disconnected or task cancelled; cleanup happens in finally.
            return
        finally:
            if temp_file is not None:
                try:
                    temp_file.close()
                except OSError:
                    pass
            if not committed:
                self._cleanup_temp(temp_path)
            async with self._in_flight_lock:
                self._in_flight.discard(idem_key)

    @staticmethod
    def _cleanup_temp(path: str | None) -> None:
        if path is not None:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass


app = StreamingIngestApp()


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    args = parser.parse_args()

    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        timeout_keep_alive=5,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
