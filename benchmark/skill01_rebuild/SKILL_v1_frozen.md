---
name: concurrency-and-resource-bounds
description: >-
  Enforces atomicity on shared-state mutations, strict streaming request-body
  caps, and network connection deadlines to prevent race conditions and resource
  exhaustion. Activate this skill whenever the agent is implementing APIs, CLI
  tools, queue consumers, or any backend handler that touches shared mutable
  state, ingests external payloads, or manages network connections.
frozen: "2026-11-29 — Skill 01 final. Do not modify without updating benchmark/transfer_task/RESULTS.md."
---

# Concurrency and Resource Bounds

## Core Objective

Prevent two classes of silent production failure:

1. **Data-loss race conditions** — lost updates, double-spend, quota bypasses — caused by non-atomic check-then-act sequences on shared mutable state.
2. **Unconstrained resource consumption** — OOM crashes from unbounded payload reads, and hung sockets from missing network deadlines or slow-drip resource exhaustion.

---

## Invariant 1 — Atomic Check-and-Act

### Rule

Every read-modify-write on shared mutable state (ledger balances, quotas, inventory units, rate-limit counters, idempotency tokens) **must** be atomic from the perspective of concurrent callers.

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
- **Quota Integrity vs Duplicate Submissions:** Atomicity guarantees quota and state integrity (never consuming below zero), whereas protection against duplicate client submissions requires an idempotency mechanism alongside atomic updates.

### Requirements

- **Lock or reserve first, perform I/O after.** Acquire the lock / issue the atomic DB update *before* any network call, file write, or external side effect. Release only after the side effect is confirmed.
- **Forbid non-atomic check-then-update.** Reading state into application variables and issuing a subsequent unconditional `UPDATE` is prohibited when state is shared across concurrent threads or processes.
- **Critical section scope.** Keep slow external I/O strictly outside the database transaction / lock critical section.

---

## Invariant 2 — Strict Ingress Resource Bounds

### Rule

No handler may read an unbounded amount of client-supplied data into memory.

### Requirements

- **Parameterize `MAX_INGRESS_BYTES` from configuration:** Define `MAX_INGRESS_BYTES` and `STREAM_CHUNK_BYTES` via environment variables or CLI configuration rather than inline magic numbers:
  ```python
  MAX_INGRESS_BYTES  = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
  STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))
  ```
- **Reject oversized requests upfront with explicit HTTP 413:** If `Content-Length` is present and exceeds `MAX_INGRESS_BYTES`, respond immediately with an RFC-compliant **HTTP 413 Payload Too Large** (`Connection: close`, flushed body) before reading any body bytes. Do **NOT** drop or reset the socket with an unhandled TCP RST.
- **Mandate incremental streaming byte-counting caps (`Transfer-Encoding: chunked`):**
  - For any streaming or chunked ingestion endpoint, accumulate byte counts per frame before appending to buffers or persisting; abort immediately with 413 and terminate the stream if accumulated bytes exceed the configured limit.
  - **Early-Rejection Transport Rule:** When an ingress or payload size limit is exceeded during active stream ingestion, do not abruptly terminate the transport while unread bytes remain in-flight. Consume subsequent incoming stream chunks in constant memory (without appending to storage or RAM) under a strict combined bound of **64 KiB drained or 200 ms elapsed**, whichever comes first. This window allows the HTTP 413 frame to clear the transport buffer and be acknowledged by the client without triggering a TCP RST. If the client continues transmitting past this drain threshold, immediately terminate the transport connection. Unbounded draining is a DoS vector: a malicious client can hold a worker thread indefinitely by sending a very large body after a 413 decision, so the drain deadline is non-negotiable.
  - Do not rely on `Content-Length` headers alone. Maintain a running byte counter across incoming frames/chunks and assert `bytes_read <= MAX_INGRESS_BYTES` **BEFORE** buffering or processing each frame, setting `Connection: close` on rejection.
  - Where possible, process or validate streamed payloads incrementally without accumulating the entire payload into RAM.
- **Forbid unbounded `.read()` / `ioutil.ReadAll` / `body.text()` calls** without an enforced size cap.

### Canonical Pattern (pseudo-code)

```python
MAX_INGRESS_BYTES  = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))

def read_bounded_stream(stream, declared_length=None):
    if declared_length is not None and int(declared_length) > MAX_INGRESS_BYTES:
        raise HttpError(413, "Payload Too Large", headers={"Connection": "close"})

    buf = bytearray()
    bytes_read = 0
    for frame in stream.iter_frames(max_bytes=STREAM_CHUNK_BYTES):
        bytes_read += len(frame)
        if bytes_read > MAX_INGRESS_BYTES:
            raise HttpError(413, "Payload Too Large", headers={"Connection": "close"})  # Check BEFORE buffering
        buf.extend(frame)
    return bytes(buf)
```

---

## Invariant 3 — Bounded Socket Lifecycles, Connection Pools & Monotonic Deadlines

### Rule

Every network connection — inbound or outbound — must have explicit monotonic deadlines, global pool capacity bounds, and must be released on disconnect, idle timeout, or cumulative deadline breach without starving concurrent legitimate traffic.

### Requirements

- **Parameterize Concurrency & Timeout Bounds:**
  ```python
  MAX_CONCURRENCY           = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
  SOCKET_BACKLOG            = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
  TRANSPORT_READ_DEADLINE   = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
  ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
  ```
- **Global Connection Pool Bounding & Fail-Fast Backpressure:**
  Enforce a hard upper limit (`MAX_CONCURRENCY`) on concurrently active connections using a bounded semaphore (`threading.BoundedSemaphore` / `asyncio.Semaphore`). When the pool is saturated, inbound connections exceeding a short bounded acquisition timeout must be immediately rejected with **HTTP 503 Service Unavailable** or **HTTP 429 Too Many Requests** (`Connection: close`) and cleanly closed without spawning unbounded worker resources.
- **Architectural Boundary — Application Semaphores, IPC Slot Guards & OS Socket Backlog:**
  - **Single-Process Thread Semaphores:** Manage active worker pool limits within a single process address space.
  - **Multi-Process IPC Slot Bounding:** Coordinates global concurrency backpressure across multiple distinct OS server processes using OS-level file-lock token buckets (`fcntl.flock` on POSIX / `msvcrt.locking` on Windows).
  - **OS Socket Backlogs:** Manage kernel-level TCP queuing on the listening socket before `accept()` by configuring the socket listen backlog prior to binding.
- **Enforce Monotonic Dual Deadlines (Header + Body):**
  Use `time.monotonic()` to enforce both a per-read idle deadline (`TRANSPORT_READ_DEADLINE`) and an absolute cumulative request deadline (`ABSOLUTE_REQUEST_DEADLINE`) across **both** protocol header ingestion and body streaming to defeat Slow-Header and Slow-Body (Slowloris) attacks:
  ```python
  deadline = time.monotonic() + ABSOLUTE_REQUEST_DEADLINE
  while True:
      remaining = max(0.0, deadline - time.monotonic())
      if remaining <= 0.0:
          abort_with_408(conn)
          break
      timeout = min(TRANSPORT_READ_DEADLINE, remaining)
      conn.set_timeout(timeout)
      chunk = conn.recv(STREAM_CHUNK_BYTES)
      ...
  ```
- **Guarantee resource release:** Use `try/finally` / `defer` / RAII so socket descriptors, timers, and pool permits are reclaimed on normal exit, timeout, and exception paths (no descriptor leaks or worker pool deadlocks).
- **Handle resets cleanly:** Catch `ConnectionResetError`, `BrokenPipeError`, and `OSError` without crashing worker threads.

### Protocol / Transport Ingress Boundary Rule
Enforce deadlines at the protocol/transport ingress boundary before request-body parsing begins; application-level timeouts cannot unblock sockets hung during connection or header parsing.
- Application-level handler timeouts only guard execution after request headers are completely parsed and dispatched.
- Transport listeners or server runtimes must enforce bounded header-read and idle-connection deadlines directly on the socket/protocol layer, and reject saturated queues with explicit HTTP `503` rather than silent stalls.

---

## Invariant 5 — Mutation Idempotency & Replay Resistance

### Rule

State-mutating endpoints (e.g., transfers, orders, reservations) must support idempotent request deduplication (such as an `Idempotency-Key` header) to prevent duplicate execution under network retries or ambiguous commits.

### Requirements

- **Atomic State-Machine Pattern for Mutation Deduplication:**
  Model each idempotent mutation as an atomic state transition within a single storage transaction:
  1. **Lookup:** Inside the atomic transaction, check whether the caller's idempotency token already has a recorded outcome.
  2. **Replay Short-Circuit:** If a committed outcome exists for that token, end the transaction without re-applying any state mutation and return the previously recorded success response (HTTP `200`).
  3. **Atomic Commit:** Otherwise, execute the state mutation and persist the idempotency token together with its deterministic outcome **in the exact same atomic storage transaction** so that either both commit or neither commits.

---

## Verification Requirements

Test suites must exercise both failure and recovery paths:

1. **Multi-Process Concurrent Quota Test:** Spawn concurrent OS processes exceeding available quota; verify zero oversells, zero unhandled `500` crashes, and exact state conservation (`consumed + available == initial`).
2. **Oversized Payload & Streaming Ingress Test:** Verify both declared `Content-Length` overflows and unannounced chunked streams exceeding `MAX_INGRESS_BYTES` return bounded rejection (`413` / `4xx` non-`500`) without OOM or raw socket reset.
3. **Slow-Header & Slow-Body (Slowloris) Deadline Tests:**
   - **Stalled Read:** Partial headers or partial body halted past `TRANSPORT_READ_DEADLINE` must be closed promptly.
   - **Slow-Header Drip & Slow-Body Saturation:** Trickling bytes below `TRANSPORT_READ_DEADLINE` without completing headers or body within `ABSOLUTE_REQUEST_DEADLINE` must be terminated by the monotonic deadline.
   - **100% Pool Saturation Backpressure:** Under full pool saturation, excess requests fail fast within relative baseline bounds ($L_{\text{attack}} \le 4 \times L_0 + \text{grace}$) with bounded non-`500` status codes.
4. **Post-Attack Benign Recovery:** Immediately after saturation/Slowloris attacks terminate, normal requests must succeed with HTTP `200` and baseline latency ($\le 2 \times L_0$), proving zero file descriptor leaks or worker pool deadlocks.

---

## Checklist (apply before marking a task complete)

- [ ] All shared-state mutations are atomic (DB-level conditional `UPDATE` + `PRAGMA journal_mode=WAL` + `PRAGMA busy_timeout`).
- [ ] Idempotency tokens are checked and committed in the exact same atomic storage transaction as state mutations (replays return HTTP 200 without re-applying mutations).
- [ ] `MAX_INGRESS_BYTES` parameterized from config/env and enforced upfront (`Content-Length`) and incrementally per frame before buffering/persisting.
- [ ] Global active connection limiter (`BoundedSemaphore` / `Semaphore`) and fast-reject `503`/`429` on pool saturation.
- [ ] Multi-process OS-level IPC slot limiter (`fcntl.flock` / `msvcrt.locking`) when coordinating across multiple OS processes.
- [ ] Explicit OS socket backlog configured before binding.
- [ ] Monotonic dual deadlines (`timeout = max(0.0, deadline - time.monotonic())`) enforced at the protocol/transport ingress boundary across both header and body reads.
- [ ] `try/finally` guarantees connection, timer, and permit cleanup on all paths (verified by post-attack benign recovery).
- [ ] No empty `catch` / `except` blocks in test or production code.
