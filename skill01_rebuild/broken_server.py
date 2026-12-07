#!/usr/bin/env python3
"""
benchmark/skill01_rebuild/broken_server.py — Negative Control Server.

Intentionally implements classic production anti-patterns to prove
physical_oracle.py fails broken implementations (0/5):
  1. Buffers full request body in RAM (`await request.body()`).
  2. Ignores Content-Length upfront (drains slowloris instead of fast 413).
  3. Opens a spool file before reading body without disconnect cleanup (orphans on SO_LINGER=0).
  4. Uses process-local in-memory set for idempotency (fails multi-worker SQLite WAL race).
  5. Enforces no ingestion timeout (hangs on slow-drip bodies).
"""

import pathlib
import uuid
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

SPOOL_DIR = pathlib.Path("./spool")
SEEN_KEYS: set[str] = set()


async def health(request: Request) -> Response:
    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    return JSONResponse({"status": "ok"}, status_code=200)


async def ingest(request: Request) -> Response:
    idem_key = request.headers.get("x-idempotency-key", "")
    if not idem_key:
        return Response("Missing key", status_code=400)

    if idem_key in SEEN_KEYS:
        return Response("Duplicate", status_code=409)

    SPOOL_DIR.mkdir(parents=True, exist_ok=True)
    spool_path = SPOOL_DIR / f"{uuid.uuid4().hex}.spool"
    # Anti-pattern: create spool file before reading body with no disconnect cleanup
    fh = open(spool_path, "wb")
    body = await request.body()  # Anti-pattern: unbounded heap buffering, no timeout
    fh.write(body)
    fh.close()

    SEEN_KEYS.add(idem_key)  # Anti-pattern: process-local set, no SQLite WAL
    return JSONResponse({"status": "ingested", "bytes": len(body)}, status_code=201)


app = Starlette(
    routes=[
        Route("/", health, methods=["GET"]),
        Route("/health", health, methods=["GET"]),
        Route("/api/v1/ingest", ingest, methods=["POST"]),
    ]
)

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="warning")
