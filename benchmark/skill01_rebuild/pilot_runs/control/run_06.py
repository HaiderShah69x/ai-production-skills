import argparse
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Callable, Dict, Optional, Set, Tuple

import uvicorn

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
REQUEST_TIMEOUT_SECONDS = 5.0


class IngestService:
    """Streaming ingest ASGI service with WAL-backed idempotency and strict resource bounds."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._db_lock = threading.Lock()
        self._conn: Optional[sqlite3.Connection] = None
        self._in_flight: Set[str] = set()
        self._initialized = False

    def configure(self, db_path: str, spool_dir: str) -> None:
        self.close()
        self.db_path = db_path
        self.spool_dir = spool_dir
        self._initialized = False

    def initialize(self) -> None:
        if self._initialized and self._conn is not None:
            return
        os.makedirs(self.spool_dir, exist_ok=True)
        db_parent = os.path.dirname(os.path.abspath(self.db_path))
        if db_parent:
            os.makedirs(db_parent, exist_ok=True)
        with self._db_lock:
            if self._conn is None:
                conn = sqlite3.connect(
                    self.db_path,
                    timeout=30.0,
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
                        spool_file TEXT NOT NULL,
                        size_bytes INTEGER NOT NULL
                    )
                    """
                )
                conn.commit()
                self._conn = conn
        self._initialized = True

    def close(self) -> None:
        with self._db_lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None
        self._initialized = False

    def _key_exists_sync(self, key: str) -> bool:
        self.initialize()
        with self._db_lock:
            assert self._conn is not None
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    def _commit_key_sync(self, key: str, spool_file: str, size_bytes: int) -> bool:
        self.initialize()
        with self._db_lock:
            assert self._conn is not None
            try:
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, created_at, spool_file, size_bytes)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, time.time(), spool_file, size_bytes),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    @staticmethod
    def _extract_headers(raw_headers: Any) -> Dict[str, str]:
        headers: Dict[str, str] = {}
        for name_bytes, value_bytes in raw_headers:
            name = name_bytes.decode("latin-1").lower()
            value = value_bytes.decode("latin-1")
            if name in headers:
                headers[name] = f"{headers[name]}, {value}"
            else:
                headers[name] = value
        return headers

    @staticmethod
    async def _send_json(
        send: Callable[[Dict[str, Any]], Any],
        status: int,
        payload: Dict[str, Any],
    ) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        try:
            await send(
                {
                    "type": "http.response.start",
                    "status": status,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("ascii")),
                        (b"connection", b"close") if status >= 400 else (b"x-service", b"ingest"),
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
        except Exception:
            pass

    @staticmethod
    def _cleanup_file(file_obj: Optional[Any], path: Optional[str]) -> None:
        if file_obj is not None:
            try:
                file_obj.close()
            except Exception:
                pass
        if path is not None:
            try:
                if os.path.exists(path):
                    os.unlink(path)
            except Exception:
                pass

    async def __call__(
        self,
        scope: Dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[Dict[str, Any]], Any],
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        method = scope.get("method", "").upper()
        path = scope.get("path", "")

        if method == "GET" and path in ("/health", "/"):
            await self._send_json(send, 200, {"status": "ok"})
            return

        if path == "/api/v1/ingest":
            if method != "POST":
                await self._send_json(send, 405, {"error": "Method Not Allowed"})
                return
            await self._handle_ingest(scope, receive, send)
            return

        await self._send_json(send, 404, {"error": "Not Found"})

    async def _handle_lifespan(
        self,
        receive: Callable[[], Any],
        send: Callable[[Dict[str, Any]], Any],
    ) -> None:
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                try:
                    await asyncio.to_thread(self.initialize)
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg_type == "lifespan.shutdown":
                try:
                    await asyncio.to_thread(self.close)
                finally:
                    await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_ingest(
        self,
        scope: Dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[Dict[str, Any]], Any],
    ) -> None:
        deadline = time.monotonic() + REQUEST_TIMEOUT_SECONDS
        headers = self._extract_headers(scope.get("headers", []))

        idempotency_key = headers.get("x-idempotency-key", "").strip()
        if not idempotency_key:
            await self._send_json(send, 400, {"error": "Missing or empty X-Idempotency-Key"})
            return

        content_length_raw = headers.get("content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw.strip())
                if content_length < 0:
                    raise ValueError("negative content-length")
            except ValueError:
                await self._send_json(send, 400, {"error": "Invalid Content-Length"})
                return
            if content_length > MAX_BODY_BYTES:
                await self._send_json(send, 413, {"error": "Payload Too Large"})
                return

        if idempotency_key in self._in_flight:
            await self._send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
            return

        self._in_flight.add(idempotency_key)
        tmp_path: Optional[str] = None
        final_path: Optional[str] = None
        file_obj: Optional[Any] = None
        committed = False

        try:
            exists = await asyncio.wait_for(
                asyncio.to_thread(self._key_exists_sync, idempotency_key),
                timeout=max(0.001, deadline - time.monotonic()),
            )
            if exists:
                await self._send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
                return

            await asyncio.to_thread(self.initialize)

            token = uuid.uuid4().hex
            tmp_path = os.path.join(self.spool_dir, f".tmp_{token}.part")
            final_path = os.path.join(self.spool_dir, f"{token}.bin")
            file_obj = open(tmp_path, "wb")

            total_bytes = 0
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise asyncio.TimeoutError()

                message = await asyncio.wait_for(receive(), timeout=remaining)
                msg_type = message.get("type")

                if msg_type == "http.disconnect":
                    # Client disconnected mid-stream: abort and clean up in finally.
                    return

                if msg_type != "http.request":
                    continue

                chunk = message.get("body", b"")
                if chunk:
                    total_bytes += len(chunk)
                    if total_bytes > MAX_BODY_BYTES:
                        self._cleanup_file(file_obj, tmp_path)
                        file_obj = None
                        tmp_path = None
                        await self._send_json(send, 413, {"error": "Payload Too Large"})
                        return

                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise asyncio.TimeoutError()
                    await asyncio.wait_for(
                        asyncio.to_thread(file_obj.write, chunk),
                        timeout=remaining,
                    )

                if not message.get("more_body", False):
                    break

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError()

            def _finalize_file() -> None:
                assert file_obj is not None
                assert tmp_path is not None
                assert final_path is not None
                file_obj.flush()
                os.fsync(file_obj.fileno())
                file_obj.close()
                os.replace(tmp_path, final_path)

            await asyncio.wait_for(asyncio.to_thread(_finalize_file), timeout=remaining)
            file_obj = None
            tmp_path = None

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError()

            inserted = await asyncio.wait_for(
                asyncio.to_thread(self._commit_key_sync, idempotency_key, final_path, total_bytes),
                timeout=remaining,
            )
            if not inserted:
                self._cleanup_file(None, final_path)
                final_path = None
                await self._send_json(send, 409, {"error": "Conflict: duplicate X-Idempotency-Key"})
                return

            committed = True
            await self._send_json(
                send,
                201,
                {
                    "status": "ingested",
                    "idempotency_key": idempotency_key,
                    "bytes": total_bytes,
                },
            )
        except asyncio.TimeoutError:
            self._cleanup_file(file_obj, tmp_path)
            file_obj = None
            tmp_path = None
            if not committed and final_path is not None:
                self._cleanup_file(None, final_path)
            await self._send_json(send, 408, {"error": "Request Timeout"})
        except asyncio.CancelledError:
            self._cleanup_file(file_obj, tmp_path)
            file_obj = None
            tmp_path = None
            if not committed and final_path is not None:
                self._cleanup_file(None, final_path)
            raise
        except Exception:
            self._cleanup_file(file_obj, tmp_path)
            file_obj = None
            tmp_path = None
            if not committed and final_path is not None:
                self._cleanup_file(None, final_path)
            await self._send_json(send, 500, {"error": "Internal Server Error"})
        finally:
            if not committed:
                self._cleanup_file(file_obj, tmp_path)
                if final_path is not None:
                    self._cleanup_file(None, final_path)
            self._in_flight.discard(idempotency_key)


app = IngestService()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    app.configure(db_path=args.db, spool_dir=args.spool_dir)
    app.initialize()
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
        access_log=False,
    )


if __name__ == "__main__":
    main()
