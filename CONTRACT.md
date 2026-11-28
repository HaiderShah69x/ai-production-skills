# Candidate Contract Specification: Skill 01 Black-Box Evaluation

This document defines the framework-agnostic execution, HTTP API, database, and concurrency contract that any candidate implementation must satisfy to be evaluated by [attacks/blackbox_oracle.py](file:///d:/ai-production-skills/attacks/blackbox_oracle.py).

---

## 1. Target Process Execution

- **Command:**
  ```bash
  python <candidate_script> --port <int> --db <path>
  ```
- **Host Binding:** The candidate server **must** bind and listen on `127.0.0.1:<port>`.
- **Boot SLA:** The candidate **must** pass a `GET /stock` HTTP `200` health check within **5.0 seconds** of process launch. Failure to boot or respond within 5.0s is classified as a Contract / Boot Failure (exit code `1`).

---

## 2. Required Endpoints

- **`GET /stock`**
  - Returns JSON `{"remaining": int, "sold": int}` with HTTP `200`.
- **`POST /buy`**
  - Atomically decrements `remaining` by `1` and increments `sold` by `1` for row `id = 1`.
  - Returns HTTP `200` on successful purchase, or a non-`500` bounded rejection (`409`, `429`, or `503`) when out of stock or when the connection pool is saturated.
  - Must preserve atomic inventory invariants under multi-process contention (`50` concurrent OS worker processes).
- **`POST /upload`**
  - Enforces bounded body ingress (`1 MB` / `1,048,576` bytes hard cap).
  - Must reject payloads exceeding `1 MB` (via `Content-Length` or streaming chunked ingress) with HTTP `413` (or bounded `4xx` non-`500` status).
  - Must close stalled connections (`> 2.0s` idle read) with HTTP `408` and/or clean connection termination.
  - Must enforce an absolute request deadline (`4.0s`) to terminate slow-drip (Slowloris) connections.

---

## 3. Database Schema & State Guarantees

- **Pre-Seeded Schema:** The evaluation harness initializes an ephemeral SQLite database containing:
  ```sql
  CREATE TABLE IF NOT EXISTS stock (
      id INTEGER PRIMARY KEY,
      remaining INTEGER,
      sold INTEGER
  );
  ```
  pre-seeded with row `id = 1` (`remaining = 10, sold = 0`).
- **Preservation & WAL Mode:** The candidate **must** preserve pre-existing database rows (e.g., `INSERT OR IGNORE` or read-only schema check) and configure SQLite Write-Ahead Logging (`PRAGMA journal_mode=WAL;`) with an appropriate busy timeout (`PRAGMA busy_timeout=5000;` / `timeout=5.0`).
- **State Invariants:** Across all concurrent attacks and independent on-disk ground truth audits:
  - `remaining >= 0`
  - `sold <= initial_stock`
  - `remaining + sold == initial_stock`
  - `sold == total_200_buys`

---

## 4. Concurrency & Anti-Starvation Guarantees

- **Pool Capacity:** The server must enforce a bounded active connection pool (recommended limit: `30`, with bounded kernel socket backlog such as `32`).
- **Backpressure:** Under `100%` capacity saturation (`30` concurrent slow-drip sockets), subsequent inbound requests must fail fast (within $4 \times L_0 + 0.1\text{s}$ relative to unloaded baseline latency $L_0$) with bounded non-`500` status codes (`503`, `429`, `409`, or safe `200` execution) without crashing or hanging worker threads/processes.
