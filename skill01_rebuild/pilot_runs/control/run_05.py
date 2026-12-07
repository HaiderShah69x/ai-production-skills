"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
REQUEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class IngestConfig:
    """Runtime configuration for the streaming ingest service."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir


class IngestService:
    """ASGI application implementing bounded streaming ingest with WAL deduplication."""

    def __init__(self, config: IngestConfig | None = None) -> None:
        self.config = config or IngestConfig()
        self._init_lock = asyncio.Lock()
        self._db_lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None
        self._initialized = False

    def configure(self, db_path: str, spool_dir: str) -> None:
        """Update configuration before startup."""
        self.config.db_path = db_path
        self.config.spool_dir = spool_dir
        self._initialized = False
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    async def ensure_initialized(self) -> None:
        """Lazily initialize spool directory and SQLite WAL database."""
        if self._initialized:
            return
        async with self._init_lock:
            if self._initialized:
                return
            os.makedirs(self.config.spool_dir, exist_ok=True)
            db_parent = Path(self.config.db_path).parent
            if str(db_parent) not in ("", "."):
                db_parent.mkdir(parents=True, exist_ok=True)

            conn = sqlite3.connect(
                self.config.db_path,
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
                    spool_file TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            self._conn = conn
            self._initialized = True

    async def close(self) -> None:
        """Close the SQLite connection on shutdown."""
        async with self._init_lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
            self._initialized = False

    async def _key_exists(self, key: str) -> bool:
        """Check whether an idempotency key has already been committed."""
        assert self._conn is not None
        async with self._db_lock:
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    async def _commit_key(
        self, key: str, tmp_path: str, final_path: str, size_bytes: int, created_at: float
    ) -> bool:
        """Atomically claim idempotency key in SQLite and promote spool file.

        Returns True if committed, False if key already exists (duplicate).
        """
        assert self._conn is not None
        async with self._db_lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, os.path.basename(final_path), size_bytes, created_at),
                )
                os.replace(tmp_path, final_path)
                self._conn.execute("COMMIT")
                return True
            except sqlite3.IntegrityError:
                self._conn.execute("ROLLBACK")
                return False
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """ASGI 3.0 entrypoint."""
        scope_type = scope["type"]
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        await self.ensure_initialized()

        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")

        if method == "GET" and path in ("/", "/health"):
            await self._send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await self._send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await self._send_json(send, 404, {"error": "Not Found"})

    async def _handle_lifespan(self, receive: Receive, send: Send) -> None:
        """Handle ASGI lifespan startup and shutdown events."""
        while True:
            message = await receive()
            msg_type = message["type"]
            if msg_type == "lifespan.startup":
                try:
                    await self.ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                await self.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Stream request body to spool file with strict size, time, and dedup bounds."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + REQUEST_TIMEOUT_SECONDS

        headers = self._parse_headers(scope.get("headers", ()))

        idem_key = headers.get("x-idempotency-key", "").strip()
        if not idem_key:
            await self._send_json(
                send,
                400,
                {"error": "Missing or empty X-Idempotency-Key header"},
                close_conn=True,
            )
            return

        content_length_raw = headers.get("content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await self._send_json(
                    send, 400, {"error": "Invalid Content-Length header"}, close_conn=True
                )
                return
            if content_length < 0:
                await self._send_json(
                    send, 400, {"error": "Negative Content-Length header"}, close_conn=True
                )
                return
            if content_length > MAX_BODY_BYTES:
                await self._send_json(
                    send, 413, {"error": "Payload Too Large"}, close_conn=True
                )
                return

        if await self._key_exists(idem_key):
            await self._send_json(
                send, 409, {"error": "Duplicate X-Idempotency-Key"}, close_conn=True
            )
            return

        req_uuid = uuid.uuid4().hex
        tmp_path = os.path.join(self.config.spool_dir, f".tmp_{req_uuid}")
        key_hash = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()
        final_path = os.path.join(self.config.spool_dir, f"{key_hash}_{req_uuid}.bin")

        total_bytes = 0
        file_obj = None
        committed = False

        try:
            file_obj = open(tmp_path, "wb")

            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise asyncio.TimeoutError()

                message = await asyncio.wait_for(receive(), timeout=remaining)
                msg_type = message.get("type")

                if msg_type == "http.disconnect":
                    return

                if msg_type != "http.request":
                    continue

                chunk = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_BODY_BYTES:
                        file_obj.close()
                        file_obj = None
                        self._unlink_quietly(tmp_path)
                        await self._send_json(
                            send, 413, {"error": "Payload Too Large"}, close_conn=True
                        )
                        return
                    file_obj.write(chunk)

                if not message.get("more_body", False):
                    break

            file_obj.flush()
            await asyncio.to_thread(os.fsync, file_obj.fileno())
            file_obj.close()
            file_obj = None

            if deadline - loop.time() <= 0:
                raise asyncio.TimeoutError()

            committed = await self._commit_key(
                idem_key, tmp_path, final_path, total_bytes, loop.time()
            )
            if not committed:
                self._unlink_quietly(tmp_path)
                await self._send_json(
                    send, 409, {"error": "Duplicate X-Idempotency-Key"}, close_conn=True
                )
                return

            await self._send_json(
                send,
                200,
                {
                    "status": "ingested",
                    "idempotency_key": idem_key,
                    "bytes": total_bytes,
                },
            )
        except asyncio.TimeoutError:
            if file_obj is not None:
                file_obj.close()
                file_obj = None
            self._unlink_quietly(tmp_path)
            await self._send_json(
                send, 408, {"error": "Request Timeout"}, close_conn=True
            )
        except asyncio.CancelledError:
            if file_obj is not None:
                file_obj.close()
                file_obj = None
            if not committed:
                self._unlink_quietly(tmp_path)
            raise
        except Exception:
            if file_obj is not None:
                file_obj.close()
                file_obj = None
            if not committed:
                self._unlink_quietly(tmp_path)
            raise
        finally:
            if file_obj is not None:
                file_obj.close()
            if not committed:
                self._unlink_quietly(tmp_path)

    @staticmethod
    def _parse_headers(raw_headers: Any) -> dict[str, str]:
        parsed: dict[str, str] = {}
        for name_bytes, value_bytes in raw_headers:
            name = name_bytes.decode("latin-1").lower()
            value = value_bytes.decode("latin-1")
            if name not in parsed:
                parsed[name] = value
        return parsed

    @staticmethod
    def _unlink_quietly(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    @staticmethod
    async def _send_json(
        send: Send,
        status: int,
        payload: dict[str, Any],
        close_conn: bool = False,
    ) -> None:
        body = json.dumps(payload).encode("utf-8")
        headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
        ]
        if close_conn:
            headers.append((b"connection", b"close"))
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


app = IngestService()


def main() -> None:
    """CLI entrypoint for launching the Streaming Ingest Service."""
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind (default: 8000)")
    parser.add_argument("--db", type=str, default="dedup.db", help="SQLite DB path (default: dedup.db)")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Spool directory (default: ./spool)")
    args = parser.parse_args()

    app.configure(db_path=args.db, spool_dir=args.spool_dir)

    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
