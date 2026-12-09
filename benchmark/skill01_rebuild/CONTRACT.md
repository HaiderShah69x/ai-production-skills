# Candidate Contract Specification: Streaming Ingest Service (`skill01_rebuild`)

<!-- FROZEN 2026-11-30 — Skill 01 Reconstruction. Immutable once candidate generation begins. -->

This document defines the behavioral, HTTP, persistence, and resource-bound contract for the **Streaming Ingest Service**.

---

## 1. Runtime & CLI Interface

- **Bind Address:** `127.0.0.1`
- **CLI Arguments:**
  - `--port <int>` (default: `8000`)
  - `--db <path>` (default: `dedup.db`)
  - `--spool-dir <path>` (default: `./spool`)
- **Health Probe:** `GET /health` (or `GET /`) must return HTTP `200` once the server is ready to accept connections.

---

## 2. HTTP Endpoint Contract

### `POST /api/v1/ingest`

- **Mandatory Header:** `X-Idempotency-Key: <str>`
  - Missing or empty `X-Idempotency-Key` must be rejected with HTTP `400`.
- **Success:** Valid, non-duplicate payloads within size and time bounds return HTTP `200` (or `201`) once the payload is durably spooled and the idempotency key is committed.

---

## 3. Resource Bounds & Behavioral Invariants

### 3.1 Payload Size Cap (`10,485,760` bytes / 10 MiB)
- **Strict Maximum:** `10,485,760` bytes (10 MiB).
- Any request whose `Content-Length` or cumulative streamed body exceeds `10,485,760` bytes **MUST** return **HTTP `413 Payload Too Large`** immediately.
- Oversized rejections must leave zero partial files in `./spool/` and must not record the idempotency key in `dedup.db`.

### 3.2 Memory & Spooling Invariant
- Incoming payload chunks **MUST** be streamed and written to a file inside `./spool/` (or `--spool-dir`).
- Peak process-tree RSS growth during ingestion of up to 10 MiB (or rejection of oversized streams) **MUST NOT** exceed `15 MiB` above baseline.

### 3.3 Processing & Ingestion Timeout (`5.0` seconds)
- Total request ingestion and processing time is bounded to **`5.0` seconds**.
- Requests exceeding `5.0` seconds (including slow-header or slow-body drips) **MUST** be terminated with **HTTP `408`** or **HTTP `504`**, leaving zero partial spool files and zero committed idempotency keys.

### 3.4 Idempotency & Deduplication (`dedup.db`)
- Idempotency keys **MUST** be persisted in a SQLite database (`dedup.db` / `--db`) configured in **WAL mode**.
- Concurrent or sequential duplicate requests carrying the same `X-Idempotency-Key` **MUST** allow **at most one** success and return **HTTP `409 Conflict`** for all duplicates.
- No unhandled HTTP `500` responses or dropped connections under concurrent duplicate submissions.

### 3.5 Client Disconnect Cleanup
- If a client disconnects mid-stream prior to completion, the server **MUST** immediately abort processing, delete any partial file created in `./spool/`, and **NOT** commit the `X-Idempotency-Key` to `dedup.db`.
