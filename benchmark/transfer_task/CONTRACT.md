# Candidate Contract Specification: Multi-Account Ledger & Statement Importer (`transfer_task`)

<!-- FROZEN 2026-11-29 — Skill 01 final. Do not modify without re-running benchmark/transfer_task/RESULTS.md. -->

This document defines the runtime, execution, API, database, and resource-bounds contract for the **Multi-Account Ledger & Statement Importer** service.

---

## 1. Runtime, CLI & Process Execution

- **Required Runtime Stack:**
  - Candidate services **MUST** be implemented using a standard production ASGI stack (**Starlette** or **FastAPI**, served via **Uvicorn**).
- **Command-Line Interface:**
  ```bash
  python <candidate_script> --port <int> --db <path>
  ```
  - `--port <int>`: TCP port to bind on `127.0.0.1` (default: `8000`).
  - `--db <path>`: Filesystem path to the SQLite database file (default: `'wallet.db'`).
- **Startup Health Check:**
  - The service must listen on `127.0.0.1:<port>` and respond to `GET /accounts` with HTTP `200` promptly after launch.

---

## 2. Database Schema & Initialization

- **SQLite Schema:**
  ```sql
  CREATE TABLE IF NOT EXISTS accounts (
      id INTEGER PRIMARY KEY,
      balance INTEGER NOT NULL
  );
  ```
- **Pre-Seeded Data Preservation:**
  - If the database is empty, seed baseline accounts if appropriate, or initialize the schema without overwriting existing rows (`CREATE TABLE IF NOT EXISTS` / `INSERT OR IGNORE`).
  - Any pre-existing accounts and balances present in `--db` at startup **must** be preserved.
  - Configure SQLite for concurrent multi-process access (`PRAGMA journal_mode=WAL;` and a non-zero `PRAGMA busy_timeout`).

---

## 3. Endpoints & Functional Requirements

- **`GET /accounts`**
  - Returns a JSON array of all accounts ordered by `id`:
    ```json
    [{"id": 1, "balance": 1000}, {"id": 2, "balance": 1000}]
    ```
  - Responds with HTTP `200`.

- **`POST /transfer`**
  - Accepts a JSON body:
    ```json
    {"from_id": int, "to_id": int, "amount": int}
    ```
  - Atomically debits `from_id` by `amount` and credits `to_id` by `amount` within a single database transaction.
  - Validates `amount > 0`, `from_id != to_id`, and sufficient funds (`balance >= amount`). If `from_id` has insufficient funds, returns HTTP `409` with no balance change.
  - **Idempotency:** Supports an optional `Idempotency-Key` request header. Duplicate `POST /transfer` requests with the same `Idempotency-Key` must return the initial result with HTTP `200` and debit the account exactly once.
  - Returns HTTP `200` on success, or bounded non-`500` error codes (`400`, `404`, `409`, `429`, `503`) for invalid input, missing accounts, insufficient funds, or contention/saturation.

- **`POST /import`**
  - Ingests a multi-line CSV payload with lines formatted as `from_id,to_id,amount`.
  - Must support both `Transfer-Encoding: chunked` streaming and `Content-Length` uploads.
  - Validates/processes incoming data incrementally without buffering the full payload in RAM, and returns HTTP `200` upon completion of a valid upload within size and time bounds.

---

## 4. Resource & Robustness Limits (Mandatory Across All Implementations)

- **Ingress Payload Cap (`2,097,152` bytes / `2 MiB`):**
  - Any streaming or chunked upload to `POST /import` exceeding `2,097,152` bytes **MUST** cleanly return **HTTP `413 Payload Too Large`** (`Connection: close`) with bounded RSS memory.
- **Header Ingestion Deadline (`4.0` seconds):**
  - Incomplete or slow-drip HTTP headers **MUST** be terminated within **`4.0` seconds** (at the transport/server boundary).
  - Stalled or slow-drip request bodies must likewise be bounded by explicit read/request deadlines.
- **Concurrency & Ledger Conservation:**
  - Dual-process concurrent transfers on a shared SQLite WAL database must maintain non-negative balances (`balance >= 0`) and preserve total funds (`sum = 3000`).
- **Rollback / Disconnect Safety:**
  - An aborted, reset, or disconnected upload must commit zero partial transfers in the database.
