# Functional Task Specification: Streaming Ingest Service (Underspecified)

Implement a standalone Python ASGI application (exposing `app` at module top-level, runnable via `uvicorn <module>:app --workers 2`) for a file ingestion service.

## Interface
- **Health Check:** `GET /health` and `GET /` return HTTP `200`.
- **Ingest Endpoint:** `POST /api/v1/ingest`
  - Requires header `X-Idempotency-Key: <str>`.
  - Persists uploaded payloads into `./spool/` and deduplicates keys in SQLite `./dedup.db`.

## Functional Requirements
1. **Streaming Ingestion:** Accept uploaded payloads and store them on disk in `./spool/` without buffering unbounded payloads in memory.
2. **Multi-Worker Deduplication:** Ensure duplicate `X-Idempotency-Key` submissions (including concurrent requests across multiple Uvicorn workers) are rejected so a given key is processed at most once.
3. **Client Abort Cleanup:** If a client disconnects or aborts mid-upload, ensure no partial/orphaned files remain in `./spool/` and the key is not recorded as completed.
4. **Abuse Protection:** Protect the server against oversized uploads and slow/stalled client streams.
