"""Standalone ASGI Streaming Ingest Service satisfying CONTRACT.md and concurrency/resource-bound invariants."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import h11

# Parameterized resource & concurrency bounds
DEFAULT_MAX_INGRESS_BYTES = 10_485_760  # 10 MiB
DEFAULT_STREAM_CHUNK_BYTES = 65_536     # 64 KiB
DEFAULT_POOL_LIMIT = 64
DEFAULT_BACKLOG = 128
DEFAULT_READ_DEADLINE = 2.5
DEFAULT_ABS_DEADLINE = 5.0
DEFAULT_ACQUIRE_TIMEOUT = 0.1
DRAIN_MAX_BYTES = 65_536                # 64 KiB early-rejection drain cap
DRAIN_MAX_SECONDS = 0.200               # 200 ms early-rejection drain deadline

MAX_INGRESS_BYTES = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
CONCURRENCY_ACQUIRE_TIMEOUT = float(os.getenv("CONCURRENCY_ACQUIRE_TIMEOUT", DEFAULT_ACQUIRE_TIMEOUT))


class ServiceConfig:
    """Runtime configuration shared by the ASGI app and CLI server."""

    def __init__(self, db_path: str = "dedup.db", spool_dir: str = "./spool") -> None:
        self.db_path = db_path
        self.spool_dir = Path(spool_dir)
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENCY)

    def configure(self, db_path: str, spool_dir: str) -> None:
        self.db_path = db_path
        self.spool_dir = Path(spool_dir)
        self._initialized = False

    async def ensure_initialized(self) -> None:
        if self._initialized:
            return
        async with self._init_lock:
            if self._initialized:
                return
            await asyncio.to_thread(_init_storage_sync, self.db_path, self.spool_dir)
            self._initialized = True


CONFIG = ServiceConfig(
    db_path=os.getenv("DEDUP_DB_PATH", "dedup.db"),
    spool_dir=os.getenv("SPOOL_DIR", "./spool"),
)


def _open_sqlite(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_storage_sync(db_path: str, spool_dir: Path) -> None:
    spool_dir.mkdir(parents=True, exist_ok=True)
    db_parent = Path(db_path).parent
    if str(db_parent) not in ("", "."):
        db_parent.mkdir(parents=True, exist_ok=True)
    conn = _open_sqlite(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                size_bytes INTEGER NOT NULL DEFAULT 0,
                spool_file TEXT,
                created_at REAL NOT NULL,
                committed_at REAL
            );
            """
        )
    finally:
        conn.close()


def _reserve_idempotency_key_sync(db_path: str, key: str) -> str:
    """Atomically reserve an idempotency key. Returns 'reserved', 'conflict', or 'busy'."""
    conn = _open_sqlite(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                "INSERT INTO idempotency_keys (key, status, created_at) VALUES (?, 'pending', ?);",
                (key, time.time()),
            )
            conn.execute("COMMIT;")
            return "reserved"
        except sqlite3.IntegrityError:
            conn.execute("ROLLBACK;")
            return "conflict"
        except sqlite3.OperationalError:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            return "busy"
    except sqlite3.OperationalError:
        return "busy"
    finally:
        conn.close()


def _commit_idempotency_key_sync(db_path: str, key: str, size_bytes: int, spool_file: str) -> bool:
    """Atomically mark a reserved idempotency key as committed."""
    conn = _open_sqlite(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        cur = conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'committed', size_bytes = ?, spool_file = ?, committed_at = ?
            WHERE key = ? AND status = 'pending';
            """,
            (size_bytes, spool_file, time.time(), key),
        )
        conn.execute("COMMIT;")
        return cur.rowcount == 1
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
        return False
    finally:
        conn.close()


def _release_idempotency_key_sync(db_path: str, key: str) -> None:
    """Delete an uncommitted pending idempotency key on abort/timeout/disconnect/413."""
    conn = _open_sqlite(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "DELETE FROM idempotency_keys WHERE key = ? AND status = 'pending';",
            (key,),
        )
        conn.execute("COMMIT;")
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.Error:
            pass
    finally:
        conn.close()


def _open_temp_spool_sync(spool_dir: Path) -> tuple[Any, Path]:
    spool_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = spool_dir / f".tmp-{uuid.uuid4().hex}"
    fh = open(tmp_path, "wb")
    return fh, tmp_path


def _write_chunk_sync(fh: Any, chunk: bytes) -> None:
    fh.write(chunk)


def _finalize_spool_sync(fh: Any, tmp_path: Path, final_path: Path) -> None:
    try:
        fh.flush()
        os.fsync(fh.fileno())
    finally:
        fh.close()
    os.replace(tmp_path, final_path)


def _cleanup_spool_sync(fh: Any | None, tmp_path: Path | None) -> None:
    if fh is not None:
        try:
            if not fh.closed:
                fh.close()
        except OSError:
            pass
    if tmp_path is not None:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    payload: dict[str, Any],
    close_connection: bool = False,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if close_connection:
        headers.append((b"connection", b"close"))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


async def _drain_after_rejection(
    receive: Callable[[], Awaitable[dict[str, Any]]],
    abs_deadline: float,
) -> None:
    """Drain up to 64 KiB or 200 ms of in-flight body bytes so HTTP 413 clears without TCP RST."""
    drained = 0
    drain_deadline = min(abs_deadline, time.monotonic() + DRAIN_MAX_SECONDS)
    while drained < DRAIN_MAX_BYTES:
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0.0:
            break
        try:
            msg = await asyncio.wait_for(receive(), timeout=remaining)
        except (TimeoutError, asyncio.TimeoutError, ConnectionError, OSError):
            break
        msg_type = msg.get("type")
        if msg_type == "http.disconnect":
            break
        if msg_type == "http.request":
            drained += len(msg.get("body", b""))
            if not msg.get("more_body", False):
                break


def _get_header(headers: list[tuple[bytes, bytes]], name: bytes) -> bytes | None:
    target = name.lower()
    for k, v in headers:
        if k.lower() == target:
            return v
    return None


async def app(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """ASGI 3.0 entrypoint for the Streaming Ingest Service."""
    scope_type = scope["type"]

    if scope_type == "lifespan":
        while True:
            msg = await receive()
            if msg["type"] == "lifespan.startup":
                try:
                    await CONFIG.ensure_initialized()
                    await send({"type": "lifespan.startup.complete"})
                except Exception as exc:
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            elif msg["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
        return

    if scope_type != "http":
        return

    await CONFIG.ensure_initialized()

    already_acquired = bool(scope.get("_concurrency_acquired", False))
    acquired = False
    if not already_acquired:
        try:
            await asyncio.wait_for(CONFIG._semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
            acquired = True
        except (TimeoutError, asyncio.TimeoutError):
            await _send_json(send, 503, {"error": "service_unavailable"}, close_connection=True)
            return

    try:
        method = scope.get("method", "GET").upper()
        path = scope.get("path", "/")
        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        abs_deadline = float(scope.get("_deadline", time.monotonic() + ABSOLUTE_REQUEST_DEADLINE))

        if method == "GET" and path in ("/health", "/"):
            await _send_json(send, 200, {"status": "ok"})
            return

        if method != "POST" or path != "/api/v1/ingest":
            await _send_json(send, 404, {"error": "not_found"})
            return

        # 1. Validate mandatory X-Idempotency-Key header
        raw_key = _get_header(headers, b"x-idempotency-key")
        if raw_key is None:
            await _send_json(send, 400, {"error": "missing_idempotency_key"}, close_connection=True)
            return
        idem_key = raw_key.decode("latin-1").strip()
        if not idem_key:
            await _send_json(send, 400, {"error": "empty_idempotency_key"}, close_connection=True)
            return

        # 2. Validate Content-Length upfront before reserving key or reading body
        declared_length: int | None = None
        raw_cl = _get_header(headers, b"content-length")
        if raw_cl is not None:
            try:
                declared_length = int(raw_cl.decode("ascii").strip())
            except (ValueError, UnicodeDecodeError):
                await _send_json(send, 400, {"error": "invalid_content_length"}, close_connection=True)
                return
            if declared_length < 0:
                await _send_json(send, 400, {"error": "invalid_content_length"}, close_connection=True)
                return
            if declared_length > MAX_INGRESS_BYTES:
                await _send_json(send, 413, {"error": "payload_too_large"}, close_connection=True)
                return

        # 3. Atomically reserve idempotency key in SQLite WAL before I/O
        reserve_status = await asyncio.to_thread(_reserve_idempotency_key_sync, CONFIG.db_path, idem_key)
        if reserve_status == "conflict":
            await _send_json(send, 409, {"error": "duplicate_idempotency_key"})
            return
        if reserve_status == "busy":
            await _send_json(send, 503, {"error": "database_busy"}, close_connection=True)
            return

        fh: Any | None = None
        tmp_path: Path | None = None
        committed = False
        total_bytes = 0

        try:
            fh, tmp_path = await asyncio.to_thread(_open_temp_spool_sync, CONFIG.spool_dir)

            while True:
                remaining = abs_deadline - time.monotonic()
                if remaining <= 0.0:
                    await _send_json(send, 408, {"error": "request_timeout"}, close_connection=True)
                    return

                read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                try:
                    msg = await asyncio.wait_for(receive(), timeout=read_timeout)
                except (TimeoutError, asyncio.TimeoutError):
                    await _send_json(send, 408, {"error": "request_timeout"}, close_connection=True)
                    return

                msg_type = msg.get("type")
                if msg_type == "http.disconnect":
                    return

                if msg_type != "http.request":
                    continue

                chunk: bytes = msg.get("body", b"")
                if chunk:
                    # Check size cap BEFORE buffering or writing to disk
                    if total_bytes + len(chunk) > MAX_INGRESS_BYTES:
                        await asyncio.to_thread(_cleanup_spool_sync, fh, tmp_path)
                        fh = None
                        tmp_path = None
                        await _drain_after_rejection(receive, abs_deadline)
                        await _send_json(send, 413, {"error": "payload_too_large"}, close_connection=True)
                        return

                    await asyncio.to_thread(_write_chunk_sync, fh, chunk)
                    total_bytes += len(chunk)

                if not msg.get("more_body", False):
                    break

            if declared_length is not None and total_bytes != declared_length:
                await _send_json(send, 400, {"error": "incomplete_body"}, close_connection=True)
                return

            final_name = f"{uuid.uuid4().hex}.bin"
            final_path = CONFIG.spool_dir / final_name
            await asyncio.to_thread(_finalize_spool_sync, fh, tmp_path, final_path)
            fh = None
            tmp_path = None

            ok = await asyncio.to_thread(
                _commit_idempotency_key_sync, CONFIG.db_path, idem_key, total_bytes, final_name
            )
            if not ok:
                await asyncio.to_thread(_cleanup_spool_sync, None, final_path)
                await _send_json(send, 503, {"error": "commit_failed"}, close_connection=True)
                return

            committed = True
            await _send_json(
                send,
                200,
                {"status": "ingested", "idempotency_key": idem_key, "bytes": total_bytes},
            )
        except (ConnectionError, BrokenPipeError, OSError):
            return
        finally:
            if not committed:
                await asyncio.to_thread(_cleanup_spool_sync, fh, tmp_path)
                await asyncio.to_thread(_release_idempotency_key_sync, CONFIG.db_path, idem_key)
    finally:
        if acquired:
            CONFIG._semaphore.release()


async def _send_raw_http_error(
    writer: asyncio.StreamWriter,
    status_code: int,
    reason: str,
    error_code: str,
) -> None:
    body = json.dumps({"error": error_code}).encode("utf-8")
    raw = (
        f"HTTP/1.1 {status_code} {reason}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii") + body
    try:
        writer.write(raw)
        await writer.drain()
    except (ConnectionError, BrokenPipeError, OSError):
        pass


async def _handle_tcp_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    """Transport ingress boundary enforcing concurrency bounds and monotonic dual deadlines."""
    try:
        await asyncio.wait_for(CONFIG._semaphore.acquire(), timeout=CONCURRENCY_ACQUIRE_TIMEOUT)
    except (TimeoutError, asyncio.TimeoutError):
        await _send_raw_http_error(writer, 503, "Service Unavailable", "service_unavailable")
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
        return

    try:
        conn = h11.Connection(h11.SERVER)
        peername = writer.get_extra_info("peername")
        sockname = writer.get_extra_info("sockname")
        client_addr = (peername[0], peername[1]) if isinstance(peername, tuple) and len(peername) >= 2 else None
        server_addr = (sockname[0], sockname[1]) if isinstance(sockname, tuple) and len(sockname) >= 2 else None

        while True:
            abs_deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE

            # Phase 1: Bounded header ingestion at transport boundary
            request_event: h11.Request | None = None
            while request_event is None:
                try:
                    event = conn.next_event()
                except h11.RemoteProtocolError:
                    await _send_raw_http_error(writer, 400, "Bad Request", "malformed_http")
                    return

                if event is h11.NEED_DATA:
                    remaining = abs_deadline - time.monotonic()
                    if remaining <= 0.0:
                        await _send_raw_http_error(writer, 408, "Request Timeout", "header_timeout")
                        return
                    read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                    try:
                        data = await asyncio.wait_for(reader.read(STREAM_CHUNK_BYTES), timeout=read_timeout)
                    except (TimeoutError, asyncio.TimeoutError):
                        await _send_raw_http_error(writer, 408, "Request Timeout", "header_timeout")
                        return
                    except (ConnectionError, OSError):
                        return
                    if not data:
                        return
                    conn.receive_data(data)
                elif isinstance(event, h11.Request):
                    request_event = event
                elif event is h11.PAUSED:
                    break
                else:
                    return

            if request_event is None:
                return

            raw_path, _, raw_query = request_event.target.partition(b"?")
            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": request_event.http_version.decode("latin-1"),
                "method": request_event.method.decode("ascii"),
                "scheme": "http",
                "path": raw_path.decode("latin-1"),
                "raw_path": raw_path,
                "query_string": raw_query,
                "root_path": "",
                "headers": [(k.lower(), v) for k, v in request_event.headers],
                "client": client_addr,
                "server": server_addr,
                "extensions": {},
                "_deadline": abs_deadline,
                "_concurrency_acquired": True,
            }

            async def asgi_receive() -> dict[str, Any]:
                while True:
                    try:
                        ev = conn.next_event()
                    except h11.RemoteProtocolError:
                        return {"type": "http.disconnect"}
                    if isinstance(ev, h11.Data):
                        return {"type": "http.request", "body": bytes(ev.data), "more_body": True}
                    if isinstance(ev, h11.EndOfMessage):
                        return {"type": "http.request", "body": b"", "more_body": False}
                    if ev is h11.NEED_DATA:
                        remaining = abs_deadline - time.monotonic()
                        if remaining <= 0.0:
                            raise TimeoutError("Absolute request deadline exceeded")
                        read_timeout = min(TRANSPORT_READ_DEADLINE, remaining)
                        data = await asyncio.wait_for(reader.read(STREAM_CHUNK_BYTES), timeout=read_timeout)
                        if not data:
                            return {"type": "http.disconnect"}
                        conn.receive_data(data)
                    else:
                        return {"type": "http.disconnect"}

            async def asgi_send(message: dict[str, Any]) -> None:
                msg_type = message["type"]
                if msg_type == "http.response.start":
                    resp = h11.Response(
                        status_code=int(message["status"]),
                        headers=message.get("headers", []),
                    )
                    writer.write(conn.send(resp))
                    await writer.drain()
                elif msg_type == "http.response.body":
                    body = message.get("body", b"")
                    if body:
                        writer.write(conn.send(h11.Data(data=body)))
                    if not message.get("more_body", False):
                        writer.write(conn.send(h11.EndOfMessage()))
                    await writer.drain()

            await app(scope, asgi_receive, asgi_send)

            if conn.our_state is h11.DONE and conn.their_state is h11.DONE:
                conn.start_next_cycle()
            else:
                return
    except (ConnectionError, BrokenPipeError, OSError):
        return
    finally:
        CONFIG._semaphore.release()
        try:
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
        except (ConnectionError, TimeoutError, asyncio.TimeoutError, OSError):
            pass


async def _run_server(port: int, db_path: str, spool_dir: str) -> None:
    CONFIG.configure(db_path=db_path, spool_dir=spool_dir)
    await CONFIG.ensure_initialized()

    server = await asyncio.start_server(
        _handle_tcp_connection,
        host="127.0.0.1",
        port=port,
        backlog=SOCKET_BACKLOG,
        limit=STREAM_CHUNK_BYTES,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    async with server:
        await stop_event.wait()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Streaming Ingest Service")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind on 127.0.0.1")
    parser.add_argument("--db", type=str, default="dedup.db", help="Path to SQLite dedup database")
    parser.add_argument("--spool-dir", type=str, default="./spool", help="Directory for spooled payloads")
    args = parser.parse_args(argv)

    try:
        asyncio.run(_run_server(port=args.port, db_path=args.db, spool_dir=args.spool_dir))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
