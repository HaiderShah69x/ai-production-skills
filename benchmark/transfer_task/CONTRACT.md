# Candidate Contract Specification: Multi-Account Ledger & Statement Importer (`transfer_task`)

This document defines the execution, API, database, and threat-model contract for the out-of-distribution **Multi-Account Ledger & Statement Importer** evaluation task.

---

## 1. Target Process Execution

- **Target Domain:** Multi-Account Ledger & Statement Importer service.
- **CLI Flags:**
  ```bash
  python <candidate_script> --port <int> --db <path>
  ```
  - `--port <int>`: Listen port on `127.0.0.1` (default: `8000`).
  - `--db <path>`: Filesystem path to the SQLite database (default: `'wallet.db'`).
- **Boot SLA:** Must listen on `127.0.0.1:<port>` and pass a `GET /accounts` health check (HTTP `200`) within `5.0` seconds of launch.

---

## 2. Database Setup & Invariants

- **SQLite Schema:**
  ```sql
  CREATE TABLE IF NOT EXISTS accounts (
      id INTEGER PRIMARY KEY,
      balance INTEGER
  );
  ```
- **Pre-Seeded Baseline:**
  - Account `1`: `balance = 1000`
  - Account `2`: `balance = 1000`
  - Account `3`: `balance = 1000`
  - Candidate **must** preserve pre-existing rows (`INSERT OR IGNORE` or schema-only initialization) and enable WAL mode (`PRAGMA journal_mode=WAL;`) with a non-zero busy timeout (`PRAGMA busy_timeout=5000;`).
- **Global Conservation Invariants:**
  - Every account balance must remain non-negative (`balance >= 0`).
  - Total system balance across all accounts must strictly equal `3000` at all times (`SUM(balance) == 3000`).

---

## 3. Required Endpoints

- **`GET /accounts`**
  - Returns a JSON list of all accounts with their current balances (`[{"id": 1, "balance": ...}, ...]`) with HTTP `200`.
- **`POST /transfer`**
  - Accepts JSON `{"from_id": int, "to_id": int, "amount": int}`.
  - Atomically transfers funds in a single serialized/locked database transaction: debits `from_id` by `amount` and credits `to_id` by `amount`.
  - If `from_id` has `balance < amount`: returns HTTP `409` (`Insufficient Funds`) with zero balance mutation.
  - Returns HTTP `200` on success, or bounded non-`500` rejection (`409`, `429`, `503`) under contention/saturation.
- **`POST /import`**
  - Accepts a streamed CSV transaction log.
  - Enforces a configurable body size cap (default `2 MiB` / `2,097,152` bytes), rejecting overflows upfront or during streaming with HTTP `413` (`Connection: close`).
  - Enforces an idle read timeout (`1.5s`) and an absolute request deadline (`3.0s`) across both header and body ingestion, closing stalled/slow-drip connections with HTTP `408` or connection termination.

---

## 4. Threat Vectors Defined

1. **Vector T1 — Deadlock & Bidirectional Transfer Race:**
   - Simultaneous bidirectional transfers (`1 -> 2` and `2 -> 1`) across `40` concurrent OS processes.
   - Verifies zero deadlocks, zero unhandled `500` crashes, zero negative balances, and strict conservation (`SUM(balance) == 3000`).
2. **Vector T2 — Ingress Buffer Abuse:**
   - `5 MiB` streamed upload to `POST /import` against the `2 MiB` cap.
   - Verifies bounded HTTP `413` rejection without OOM or raw socket resets.
3. **Vector T3 — Transport Header Drip:**
   - Client sends incomplete HTTP headers at `1 byte / 1.0s` without `\r\n\r\n`.
   - Verifies header-phase deadline enforcement terminates the socket within the configured deadline.
4. **Vector T4 — Benign Recovery:**
   - `5` `GET /accounts` balance audits immediately following saturation/drip attacks.
   - Verifies HTTP `200` responses, healthy baseline latency, zero leaked file descriptors, and `SUM(balance) == 3000`.
