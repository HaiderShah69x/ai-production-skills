"""Standalone ASGI Streaming Ingest Service."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Awaitable, Callable

import uvicorn

MAX_BODY_BYTES = 10 * 1024 * 1024  # 10,485,760 bytes (10 MiB)
REQUEST_TIMEOUT_SECONDS = 5.0

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]

_config: dict[str, str] = {
    "db_path": os.environ.get("INGEST_DB_PATH", "dedup.db"),
    "spool_dir": os.environ.get("INGEST_SPOOL_DIR", "./spool"),
}


class DedupStore:
    """Thread-safe SQLite WAL-mode idempotency key store."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    def initialize(self) -> None:
        with self._lock:
            if self._conn is not None:
                return
            parent = os.path.dirname(os.path.abspath(self.db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = sqlite3.connect(
                self.db_path,
                timeout=REQUEST_TIMEOUT_SECONDS,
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
                    spool_file TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            self._conn = conn

    def exists(self, key: str) -> bool:
        with self._lock:
            assert self._conn is not None
            cur = self._conn.execute(
                "SELECT 1 FROM idempotency_keys WHERE key = ? LIMIT 1",
                (key,),
            )
            return cur.fetchone() is not None

    def commit_key(self, key: str, spool_file: str, size_bytes: int) -> bool:
        """Atomically insert key. Returns True if inserted, False on duplicate."""
        with self._lock:
            assert self._conn is not None
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    """
                    INSERT INTO idempotency_keys (key, spool_file, size_bytes, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (key, spool_file, size_bytes, time.time()),
                )
                self._conn.execute("COMMIT")
                return True
            except sqlite3.IntegrityError:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                return False
            except Exception:
                try:
                    self._conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None


class IngestState:
    """Holds runtime state for the ASGI application."""

    def __init__(self) -> None:
        self.init_lock = asyncio.Lock()
        self.initialized = False
        self.store: DedupStore | None = None
        self.spool_dir: str = ""
        self.inflight_lock = asyncio.Lock()
        self.inflight_keys: set[str] = set()

    async def ensure_initialized(self) -> None:
        if self.initialized:
            return
        async with self.init_lock:
            if self.initialized:
                return
            self.spool_dir = os.path.abspath(_config["spool_dir"])
            os.makedirs(self.spool_dir, exist_ok=True)
            store = DedupStore(_config["db_path"])
            await asyncio.to_thread(store.initialize)
            self.store = store
            self.initialized = True

    async def shutdown(self) -> None:
        async with self.init_lock:
            if self.store is not None:
                await asyncio.to_thread(self.store.close)
                self.store = None
            self.initialized = False


_state = IngestState()


async def _send_json(send: Send, status: int, payload: dict[str, Any]) -> None:
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
                (b"connection", b"close") if status in (408, 413) else (b"x-service", b"ingest"),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v.decode("latin-1")
    return None


def _safe_unlink(path: str | None) -> None:
    if path:
        try:
            os.unlink(path)
        except OSError:
            pass


def _finalize_file(file_obj: Any, tmp_path: str, final_path: str) -> None:
    file_obj.flush()
    os.fsync(file_obj.fileno())
    file_obj.close()
    os.replace(tmp_path, final_path)


async def _handle_lifespan(scope: Scope, receive: Receive, send: Send) -> None:
    while True:
        message = await receive()
        msg_type = message["type"]
        if msg_type == "lifespan.startup":
            try:
                await _state.ensure_initialized()
                await send({"type": "lifespan.startup.complete"})
            except Exception as exc:
                await send({"type": "lifespan.startup.failed", "message": str(exc)})
                return
        elif msg_type == "lifespan.shutdown":
            await _state.shutdown()
            await send({"type": "lifespan.shutdown.complete"})
            return


async def _handle_ingest(scope: Scope, receive: Receive, send: Send) -> None:
    await _state.ensure_initialized()
    assert _state.store is not None

    loop = asyncio.get_running_loop()
    deadline = loop.time() + REQUEST_TIMEOUT_SECONDS
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])

    # Validate X-Idempotency-Key
    idem_key = _get_header(headers, b"x-idempotency-key")
    if idem_key is None or idem_key.strip() == "":
        await _send_json(send, 400, {"detail": "Missing or empty X-Idempotency-Key header"})
        return

    # Validate Content-Length if present
    content_length_raw = _get_header(headers, b"content-length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw.strip())
        except ValueError:
            await _send_json(send, 400, {"detail": "Invalid Content-Length header"})
            return
        if content_length < 0:
            await _send_json(send, 400, {"detail": "Invalid Content-Length header"})
            return
        if content_length > MAX_BODY_BYTES:
            await _send_json(send, 413, {"detail": "Payload Too Large"})
            return

    # Deduplicate against already committed keys and concurrent in-flight keys
    already_exists = await asyncio.to_thread(_state.store.exists, idem_key)
    if already_exists:
        await _send_json(send, 409, {"detail": "Duplicate idempotency key"})
        return

    async with _state.inflight_lock:
        if idem_key in _state.inflight_keys:
            await _send_json(send, 409, {"detail": "Duplicate concurrent idempotency key"})
            return
        # Re-check DB while holding inflight_lock to close TOCTOU window
        if await asyncio.to_thread(_state.store.exists, idem_key):
            await _send_json(send, 409, {"detail": "Duplicate idempotency key"})
            return
        _state.inflight_keys.add(idem_key)

    tmp_path: str | None = None
    final_path: str | None = None
    file_obj: Any = None
    committed = False

    try:
        unique_id = uuid.uuid4().hex
        key_hash = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()[:16]
        tmp_path = os.path.join(_state.spool_dir, f".tmp_{key_hash}_{unique_id}")
        final_name = f"{key_hash}_{unique_id}.spool"
        final_path = os.path.join(_state.spool_dir, final_name)

        file_obj = await asyncio.to_thread(open, tmp_path, "wb")
        total_bytes = 0

        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError()

            message = await asyncio.wait_for(receive(), timeout=remaining)
            msg_type = message["type"]

            if msg_type == "http.disconnect":
                # Client disconnected mid-stream; abort and clean up in finally
                return

            if msg_type != "http.request":
                continue

            chunk: bytes = message.get("body", b"")
            if chunk:
                total_bytes += len(chunk)
                if total_bytes > MAX_BODY_BYTES:
                    await asyncio.to_thread(file_obj.close)
                    file_obj = None
                    _safe_unlink(tmp_path)
                    tmp_path = None
                    await _send_json(send, 413, {"detail": "Payload Too Large"})
                    return

                await asyncio.to_thread(file_obj.write, chunk)
                del chunk

            if not message.get("more_body", False):
                break

        # Ensure remaining time before finalizing
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise asyncio.TimeoutError()

        await asyncio.wait_for(
            asyncio.to_thread(_finalize_file, file_obj, tmp_path, final_path),
            timeout=remaining,
        )
        file_obj = None
        tmp_path = None

        remaining = deadline - loop.time()
        if remaining <= 0:
            raise asyncio.TimeoutError()

        inserted = await asyncio.wait_for(
            asyncio.to_thread(_state.store.commit_key, idem_key, final_name, total_bytes),
            timeout=remaining,
        )
        if not inserted:
            _safe_unlink(final_path)
            await _send_json(send, 409, {"detail": "Duplicate idempotency key"})
            return

        committed = True
        await _send_json(
            send,
            200,
            {
                "status": "ok",
                "idempotency_key": idem_key,
                "bytes": total_bytes,
            },
        )

    except asyncio.TimeoutError:
        await _send_json(send, 408, {"detail": "Request Timeout"})
    except asyncio.CancelledError:
        raise
    except Exception:
        await _send_json(send, 500, {"detail": "Internal Server Error"})
    finally:
        if file_obj is not None:
            try:
                await asyncio.to_thread(file_obj.close)
            except Exception:
                pass
        if not committed:
            _safe_unlink(tmp_path)
            _safe_unlink(final_path)
        async with _state.inflight_lock:
            _state.inflight_keys.discard(idem_key)


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """Top-level ASGI 3.0 application."""
    scope_type = scope["type"]
    if scope_type == "lifespan":
        await _handle_lifespan(scope, receive, send)
        return

    if scope_type != "http":
        return

    method = scope.get("method", "GET").upper()
    path = scope.get("path", "/")

    if method == "GET" and path in ("/", "/health"):
        await _state.ensure_initialized()
        await _send_json(send, 200, {"status": "ok"})
        return

    if path == "/api/v1/ingest":
        if method != "POST":
            await _send_json(send, 405, {"detail": "Method Not Allowed"})
            return
        await _handle_ingest(scope, receive, send)
        return

    await _send_json(send, 404, {"detail": "Not Found"})


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    args = parser.parse_args()

    _config["db_path"] = args.db
    _config["spool_dir"] = args.spool_dir

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
        access_log=False,
    )


if __name__ == "__main__":
    main()
