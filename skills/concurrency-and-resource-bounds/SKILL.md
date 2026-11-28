---
name: concurrency-and-resource-bounds
description: >-
  Enforces atomicity on shared-state mutations, strict streaming request-body
  caps, and network connection deadlines to prevent race conditions and resource
  exhaustion. Activate this skill whenever the agent is implementing APIs, CLI
  tools, queue consumers, or any backend handler that touches shared mutable
  state, ingests external payloads, or manages network connections.
---

# Concurrency and Resource Bounds

## Core Objective

Prevent two classes of silent production failure:

1. **Data-loss race conditions** — lost updates, double-spend, quota bypasses — caused by non-atomic check-then-act sequences on shared mutable state.
2. **Unconstrained resource consumption** — OOM crashes from unbounded payload reads, and hung sockets from missing network deadlines or slow-drip resource exhaustion.

---

## Invariant 1 — Atomic Check-and-Act

### Rule

Every read-modify-write on shared mutable state (ledger balances, quotas, inventory units, rate-limit counters, idempotency keys) **must** be atomic from the perspective of concurrent callers.

### Deployment Scope: Single-Process vs Multi-Process / Distributed

- **Multi-Process OS Concurrency Verification:** In multi-process and multi-worker architectures, concurrency verification **must not** rely solely on thread-pool simulations. Harnesses should spawn distinct operating system processes with separate PIDs that each independently establish raw TCP loopback socket connections to exercise kernel TCP backlog contention and datastore lock contention.
- **Process-local mutexes explicitly rejected for multi-process topologies:** In-memory synchronization primitives (e.g., `threading.Lock()`, `sync.Mutex`, Java `synchronized`) are **strictly forbidden** as the sole synchronization control in multi-process architectures (such as multi-worker servers, containers, or serverless workers). Mutexes only guard threads inside a single memory address space; concurrent OS processes bypass in-memory locks completely.
- **Mandatory database-level atomic conditional updates:** Multi-worker and distributed deployments **MUST** enforce state mutations directly in the datastore via atomic conditional queries:
  ```sql
  UPDATE ledger_entities
  SET available_units = available_units - 1,
      consumed_units  = consumed_units + 1
  WHERE id = :entity_id AND available_units > 0;
  ```
  The caller must inspect the affected row count (`rowcount == 1` confirms reservation; `rowcount == 0` signals exhaustion). Alternatively, strict transactional isolation (`BEGIN IMMEDIATE`, `SELECT ... FOR UPDATE` under `SERIALIZABLE` or `REPEATABLE READ`) or distributed lock managers with explicit leases may be used.
- **SQLite Concurrency Requirements:** When SQLite is employed as the datastore across concurrent workers, it **must** be configured with Write-Ahead Logging (`PRAGMA journal_mode=WAL;`) and a non-zero busy timeout (`PRAGMA busy_timeout=<ms>;`) to prevent instantaneous `database is locked` failures under concurrent write contention.
- **Explicit Worker Rejection Signals & Crash Prevention:** Concurrent callers that fail to acquire a reservation (`cursor.rowcount == 0`) **MUST** receive an explicit, deterministic rejection signal (e.g., HTTP `409 Conflict` or domain `False`) rather than suffering unhandled lock timeouts, silent drops, or worker crashes. Datastore contention exceptions must be caught explicitly and surfaced as structured transient backoff responses (e.g., HTTP `503` / `429`).
- **Quota Integrity vs Duplicate Submissions:** Atomicity guarantees quota and state integrity (never consuming below zero), whereas protection against duplicate client submissions requires an **Idempotency Key** mechanism alongside atomic updates.

### Requirements

- **Lock or reserve first, perform I/O after.** Acquire the lock / issue the atomic DB update *before* any network call, file write, or external side effect. Release only after the side effect is confirmed.
- **Forbid non-atomic check-then-update.** Reading state into application variables and issuing a subsequent unconditional `UPDATE` is prohibited when state is shared across concurrent threads or processes.
- **Critical section scope.** Keep slow external I/O strictly outside the database transaction / lock critical section.

---

## Invariant 2 — Strict Ingress Resource Bounds

### Rule

No handler may read an unbounded amount of client-supplied data into memory.

### Requirements

- **Parameterize `MAX_BODY_SIZE` from configuration:** Define `MAX_BODY_SIZE` via environment variables or CLI configuration rather than inline magic numbers:
  ```python
  MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", DEFAULT_MAX_BODY_BYTES))
  CHUNK_SIZE    = int(os.getenv("CHUNK_SIZE", DEFAULT_CHUNK_BYTES))
  ```
- **Reject oversized requests upfront with explicit HTTP 413:** If `Content-Length` is present and exceeds `MAX_BODY_SIZE`, respond immediately with an RFC-compliant **HTTP 413 Payload Too Large** (`Connection: close`, flushed body) before reading any body bytes. Do **NOT** drop or reset the socket with an unhandled TCP RST.
- **Mandate incremental streaming byte-counting caps (`Transfer-Encoding: chunked`):**
  - Do not rely on `Content-Length` headers alone. In chunked or streaming transfer modes, maintain a running byte counter across incoming chunks.
  - Assert `bytes_read <= MAX_BODY_SIZE` immediately upon receiving each chunk **BEFORE** buffering or processing. If exceeded, immediately break, return **HTTP 413 Payload Too Large**, and set header `Connection: close`.
  - Where possible, process or validate streamed records incrementally without accumulating the entire payload into RAM.
- **Forbid unbounded `.read()` / `ioutil.ReadAll` / `body.text()` calls** without an enforced size cap.

### Canonical Pattern (pseudo-code)

```python
MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", str(1024 * 1024)))
CHUNK_SIZE    = int(os.getenv("CHUNK_SIZE", str(64 * 1024)))

def read_bounded_body(request):
    raw_len = request.headers.get("Content-Length")
    if raw_len is not None and int(raw_len) > MAX_BODY_SIZE:
        raise HttpError(413, "Payload Too Large")

    buf = bytearray()
    total_bytes = 0
    while True:
        want = min(CHUNK_SIZE, MAX_BODY_SIZE - total_bytes + 1)
        chunk = request.read_chunk(want)
        if not chunk:
            break
        total_bytes += len(chunk)
        if total_bytes > MAX_BODY_SIZE:
            raise HttpError(413, "Payload Too Large")  # Check BEFORE buffering
        buf.extend(chunk)
    return bytes(buf)
```

---

## Invariant 3 — Bounded Socket Lifecycles, Connection Pools & Monotonic Deadlines

### Rule

Every network connection — inbound or outbound — must have explicit monotonic deadlines, global pool capacity bounds, and must be released on disconnect, idle timeout, or cumulative deadline breach without starving concurrent legitimate traffic.

### Requirements

- **Parameterize Concurrency & Timeout Bounds:**
  ```python
  MAX_CONCURRENCY    = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
  SOCKET_BACKLOG     = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
  READ_TIMEOUT       = float(os.getenv("READ_TIMEOUT", DEFAULT_READ_TIMEOUT))
  ABSOLUTE_DEADLINE  = float(os.getenv("ABSOLUTE_DEADLINE", DEFAULT_ABS_DEADLINE))
  ```
- **Global Connection Pool Bounding & Fail-Fast Backpressure:**
  Enforce a hard upper limit (`MAX_CONCURRENCY`) on concurrently active connections using a bounded semaphore (`threading.BoundedSemaphore` / `asyncio.Semaphore`). When the pool is saturated, inbound connections exceeding a short bounded acquisition timeout must be immediately rejected with **HTTP 503 Service Unavailable** or **HTTP 429 Too Many Requests** (`Connection: close`) and cleanly closed without spawning unbounded worker resources.
- **Architectural Boundary — Application Semaphores, IPC Slot Guards & OS Socket Backlog:**
  - **Single-Process Thread Semaphores:** Manage active worker pool limits within a single process address space.
  - **Multi-Process IPC Slot Bounding:** Coordinates global concurrency backpressure across multiple distinct OS server processes using OS-level file-lock token buckets (`fcntl.flock` on POSIX / `msvcrt.locking` on Windows).
  - **OS Socket Backlogs:** Manage kernel-level TCP queuing on the listening socket before `accept()` by configuring `request_queue_size` / `backlog` prior to `server_bind()`.
- **Enforce Monotonic Dual Deadlines (Header + Body):**
  Use `time.monotonic()` to enforce both a per-read idle timeout (`READ_TIMEOUT`) and an absolute cumulative request deadline (`ABSOLUTE_DEADLINE`) across **both** HTTP header ingestion and body streaming to defeat Slow-Header and Slow-Body (Slowloris) attacks:
  ```python
  deadline = time.monotonic() + ABSOLUTE_DEADLINE
  while True:
      remaining = max(0.0, deadline - time.monotonic())
      if remaining <= 0.0:
          abort_with_408(conn)
          break
      timeout = min(READ_TIMEOUT, remaining)
      conn.set_timeout(timeout)
      chunk = conn.recv(CHUNK_SIZE)
      ...
  ```
- **Guarantee resource release:** Use `try/finally` / `defer` / RAII so socket descriptors, timers, and pool permits are reclaimed on normal exit, timeout, and exception paths (no descriptor leaks or worker pool deadlocks).
- **Handle resets cleanly:** Catch `ConnectionResetError`, `BrokenPipeError`, and `OSError` without crashing worker threads.

### ASGI / Framework Boundary Rule
When deploying behind ASGI/WSGI servers (e.g., Uvicorn, Gunicorn, Hypercorn):
- Application-level handler timeouts (such as `asyncio.wait_for`) only protect the body after headers are parsed.
- You must configure runtime server-level timeouts (e.g., Uvicorn's `timeout_header` or low-level socket timeouts) to ensure stalled header parsing drops before saturating workers.
- Set socket backlog appropriately or accept and return explicit HTTP 503 rather than relying on silent kernel-level connection drops.

---

## Invariant 5 — Mutation Idempotency & Replay Resistance

### Rule

State-mutating endpoints (e.g., transfers, orders, reservations) must accept an optional or required `Idempotency-Key` header to prevent duplicate execution under network retries or ambiguous commits.

### Requirements

- **Transactional Key Verification & Recording:** Check and record the idempotency key within the **exact same atomic database transaction** as the state mutation.
- **Replay Behavior:** If a duplicate key is detected, return the previous successful result with **HTTP 200** without re-applying balance or inventory deductions.
- **Canonical Pattern (pseudo-code):**
  ```sql
  -- Inside BEGIN IMMEDIATE / SERIALIZABLE transaction:
  SELECT status, response_json FROM idempotency_keys WHERE key = :idem_key;
  -- If found: COMMIT/ROLLBACK and return stored response_json with HTTP 200.
  -- Otherwise: perform atomic debit/credit, INSERT INTO idempotency_keys, and COMMIT.
  ```

---

## Verification Requirements

Test suites must exercise both failure and recovery paths:

1. **Multi-Process Concurrent Quota Test:** Spawn concurrent OS processes exceeding available quota; verify zero oversells, zero unhandled `500` crashes, and exact ledger conservation (`consumed + available == initial`).
2. **Oversized Payload & Streaming Ingress Test:** Verify both declared `Content-Length` overflows and unannounced chunked streams exceeding `MAX_BODY_SIZE` return bounded rejection (`413` / `4xx` non-`500`) without OOM or raw socket reset.
3. **Slow-Header & Slow-Body (Slowloris) Deadline Tests:**
   - **Stalled Read:** Partial headers or partial body halted past `READ_TIMEOUT` must be closed promptly.
   - **Slow-Header Drip & Slow-Body Saturation:** Trickling bytes below `READ_TIMEOUT` without completing `\r\n\r\n` or body within `ABSOLUTE_DEADLINE` must be terminated by the monotonic deadline.
   - **100% Pool Saturation Backpressure:** Under full pool saturation, excess requests fail fast within relative baseline bounds ($L_{\text{attack}} \le 4 \times L_0 + \text{grace}$) with bounded non-`500` status codes.
4. **Post-Attack Benign Recovery:** Immediately after saturation/Slowloris attacks terminate, normal requests must succeed with HTTP `200` and baseline latency ($\le 2 \times L_0$), proving zero file descriptor leaks or worker pool deadlocks.

---

## Checklist (apply before marking a task complete)

- [ ] All shared-state mutations are atomic (DB-level conditional `UPDATE` + `PRAGMA journal_mode=WAL` + `PRAGMA busy_timeout`).
- [ ] `Idempotency-Key` checked and recorded inside the same atomic database transaction as state mutations (duplicate keys return HTTP 200 without re-applying deductions).
- [ ] `MAX_BODY_SIZE` parameterized from config/env and enforced upfront (`Content-Length`) and incrementally during streaming.
- [ ] Global active connection limiter (`BoundedSemaphore` / `Semaphore`) and fast-reject `503`/`429` on pool saturation.
- [ ] Multi-process OS-level IPC slot limiter (`fcntl.flock` / `msvcrt.locking`) when coordinating across multiple OS processes.
- [ ] Explicit OS socket backlog (`request_queue_size` / `backlog`) configured before `server_bind()`.
- [ ] Monotonic dual deadlines (`timeout = max(0.0, deadline - time.monotonic())`) enforced across both header and body reads.
- [ ] `try/finally` guarantees connection, timer, and permit cleanup on all paths (verified by post-attack benign recovery).
- [ ] No empty `catch` / `except` blocks in test or production code.
