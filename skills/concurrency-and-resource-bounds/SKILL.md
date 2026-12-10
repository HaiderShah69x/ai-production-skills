---
name: concurrency-and-resource-bounds
description: >-
  Enforces atomicity on shared-state mutations, strict streaming request-body
  caps, and network connection deadlines to prevent race conditions and resource
  exhaustion. Activate this skill whenever the agent is implementing APIs, CLI
  tools, queue consumers, or any backend handler that touches shared mutable
  state, ingests external payloads, or manages network connections.
compatibility: "Python 3.10+ for scripts/bounds_probe.py; psutil recommended. Guidance applies to any HTTP backend."
metadata:
  version: "2.1.0"
  supersedes: "v1.0 (frozen 2026-11-29), kept unchanged at benchmark/skill01_rebuild/SKILL_v1_frozen.md. Published Skill 01 results apply to v1 only."
---

# Concurrency and Resource Bounds

## Core Objective

Prevent two classes of silent production failure:

1. **Data-loss race conditions** — lost updates, double-spend, quota bypasses — caused by non-atomic check-then-act sequences on shared mutable state.
2. **Unconstrained resource consumption** — OOM crashes from unbounded payload reads, and hung sockets from missing network deadlines or slow-drip resource exhaustion.

---

## Use the Platform First

Before writing any custom transport, body-size, or concurrency limit, configure the built-in limit at the outermost layer that supports it:

1. **Reverse proxy** (e.g., nginx) — header/body timeouts, max body size, per-IP connection and rate limits.
2. **App server** (e.g., uvicorn) — concurrency caps, backlog, keep-alive, graceful shutdown, worker recycling, and header buffer caps.
3. **Web framework** (e.g., FastAPI) — request body and form limits.

- **Justify custom code:** Write hand-rolled limiters only for gaps the platform does not cover, and explain the gap in a comment.
- **Never patch private server internals:** Do not subclass or monkey-patch private internals such as uvicorn's `H11Protocol` (8 of 32 benchmark candidates did this; it can break on any upgrade).
- **Pin and upgrade:** Pin dependency versions and upgrade promptly on security advisories.

See [reference/platform-limits.md](reference/platform-limits.md) for the specific settings at each layer.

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
- **SQLite Concurrency Requirements:** When SQLite is employed as the datastore across concurrent workers, it **must** be configured with Write-Ahead Logging (`PRAGMA journal_mode=WAL;`) and a non-zero busy timeout (`PRAGMA busy_timeout=<ms>;`), **and every transaction that may write must start with `BEGIN IMMEDIATE`**. WAL + busy_timeout alone is not enough: a deferred transaction that reads first and then writes cannot upgrade its lock once another connection has committed, and fails with `SQLITE_BUSY` immediately, without waiting for the busy timeout. `BEGIN IMMEDIATE` takes the write lock up front, so the busy timeout applies. Map a lock timeout that still occurs to a structured `503` + `Retry-After`, never a `500`.
- **Explicit Worker Rejection Signals & Crash Prevention:** Concurrent callers that fail to acquire a reservation (`cursor.rowcount == 0`) **MUST** receive an explicit, deterministic rejection signal (e.g., HTTP `409 Conflict` or domain `False`) rather than suffering unhandled lock timeouts, silent drops, or worker crashes. Datastore contention exceptions must be caught explicitly and surfaced as structured transient backoff responses (e.g., HTTP `503` / `429`).
- **Quota Integrity vs Duplicate Submissions:** Atomicity guarantees quota and state integrity (never consuming below zero), whereas protection against duplicate client submissions requires an idempotency mechanism alongside atomic updates.

### Requirements

- **Reserve, then work, then commit or release (never hold a lock across I/O).** Use three short atomic steps, not one long lock:
  1. **Reserve** in a short atomic transaction: claim the unit/key by writing a durable `pending` record (with an owner id and timestamp). Commit immediately.
  2. **Work** outside any transaction or lock: stream to disk, call the external API (pass it its own idempotency key derived from yours, so a retry cannot double-charge).
  3. **Commit or release** in a second short atomic transaction: mark the reservation `completed` (only if you still own it), or delete/undo it on failure, timeout, or disconnect (in `finally`).
  A crashed worker leaves a `pending` row behind; give reservations a lease (`locked_at` + deadline + grace) after which another request may take them over.
- **Forbid non-atomic check-then-update.** Reading state into application variables and issuing a subsequent unconditional `UPDATE` is prohibited when state is shared across concurrent threads or processes.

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
  - **Early-Rejection Transport Rule:** When an ingress or payload size limit is exceeded during active stream ingestion, do not abruptly terminate the transport while unread bytes remain in-flight. Consume subsequent incoming stream chunks in constant memory (without appending to storage or RAM) under a strict combined **drain budget set from configuration** (`DRAIN_MAX_BYTES` and `DRAIN_MAX_SECONDS`), whichever is reached first. Example starting values and how to choose them are in [reference/drain-budget.md](reference/drain-budget.md). This window allows the HTTP 413 frame to clear the transport buffer and be acknowledged by the client without triggering a TCP RST. If the client continues transmitting past this drain threshold, immediately terminate the transport connection. Unbounded draining is a DoS vector: a malicious client can hold a worker thread indefinitely by sending a very large body after a 413 decision, so the drain deadline is non-negotiable.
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

    spool = tempfile.NamedTemporaryFile(dir=SPOOL_DIR, delete=False)
    completed = False
    bytes_read = 0
    try:
        for frame in stream.iter_frames(max_bytes=STREAM_CHUNK_BYTES):
            bytes_read += len(frame)
            if bytes_read > MAX_INGRESS_BYTES:
                drain_within_budget(stream, DRAIN_MAX_BYTES, DRAIN_MAX_SECONDS)
                raise HttpError(413, "Payload Too Large", headers={"Connection": "close"})  # Check BEFORE writing
            spool.write(frame)
        spool.flush()
        completed = True
        return spool.name
    finally:
        spool.close()
        if not completed:
            os.unlink(spool.name)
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

## Invariant 4 — Mutation Idempotency & Replay Resistance

### Rule

State-mutating endpoints (transfers, orders, reservations, uploads) must accept an idempotency key (e.g. `Idempotency-Key` / `X-Idempotency-Key`) so a network retry never applies the mutation twice, and a retrying client gets the **original result** back.

### Required behavior (IETF `draft-ietf-httpapi-idempotency-key-header`, Stripe-style)

| Situation | Response |
|---|---|
| Key missing on an endpoint that requires it | `400` |
| Key never seen | Process normally (reserve → work → commit, Invariant 1) |
| Same key, original request **still in flight** | `409` (client retries later) |
| Same key, original **completed**, same payload | Replay the stored status code and body; do not re-run the mutation |
| Same key, **different payload** (fingerprint mismatch) | `422` |
| Original failed or was aborted before commit | Key is released; a retry processes normally |

### Requirements

- **Store per key:** state (`pending`/`completed`), owner id, `locked_at`, a request fingerprint (e.g. SHA-256 of method + path + body), and the response status and body.
- **Scope keys** to the caller (unique on `(user_id, key)`) when the API is multi-user, so users cannot collide or probe each other's keys.
- **Commit the mutation and the key's `completed` state in the same atomic transaction**, so either both commit or neither does.
- **Expire keys** after a documented window (e.g. 24–72 h) with a background reaper; never treat the key table as a permanent log.
- **Duplicate policy is a contract choice.** Some contracts (e.g. `benchmark/skill01_rebuild/CONTRACT.md`, v1) instead require `409` for every duplicate. Follow the contract you are given; if none is given, use the table above.

---

## Invariant 5 — Outbound Calls: Timeouts, Retries and Budgets

### Rule

Every outbound remote call (HTTP, DB, queue, DNS) must have explicit connect and read timeouts bounded by the caller's remaining deadline, and retries must be bounded by a single-layer retry budget.

### Requirements

- **Explicit connect and read timeouts:** Set both connect and read timeouts on every remote call. Python `requests` has no default timeout and can hang forever.
- **Fit within the caller's deadline:** Clamp each outbound call's timeout to the caller's remaining monotonic deadline from Invariant 3 (`remaining = max(0.0, deadline - time.monotonic())`).
- **Retry at one layer only:** Never stack retries across client, proxy, and SDK layers; stacked retries multiply load (3 layers × 3 tries = 27 calls).
- **Capped exponential backoff with jitter:** Wait using exponential backoff with a maximum cap and random jitter between attempts.
- **Enforce a retry budget:** Google SRE caps at 3 attempts per request and a per-client retry ratio under 10%; AWS uses a token bucket.
- **Idempotency required for retries:** Retry only idempotent operations, or attach an idempotency key tied to Invariant 4's key.

See [reference/outbound-calls.md](reference/outbound-calls.md) for a Python example.

---

## Invariant 6 — Cancellation and Graceful Shutdown

### Rule

Never swallow `asyncio.CancelledError`, always release resources on cancellation and disconnect, and drain in-flight work within a bounded deadline on shutdown.

### Requirements

- **Propagate cancellation:** Never swallow `asyncio.CancelledError`; if you catch it to clean up, re-raise it.
- **Clean up in `finally`:** Close and delete spool files and release reservations from Invariant 1 in `finally`. Use `asyncio.shield` only for a short cleanup step that must finish.
- **Structured concurrency:** Use `asyncio.timeout()` and `TaskGroup` for structured deadlines and child tasks.
- **Graceful SIGTERM shutdown:** Stop accepting new work, drain in-flight requests within a **deadline** (uvicorn `--timeout-graceful-shutdown`), then close DB handles and pools. Use `--limit-max-requests` to recycle workers and contain slow leaks.

See [reference/cancellation-shutdown.md](reference/cancellation-shutdown.md) for correct and wrong patterns.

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

- [ ] Platform limits configured at the outermost layer first (proxy, app server, framework) before any custom limit.
- [ ] All shared-state mutations are atomic (DB-level conditional `UPDATE`, or SQLite `WAL` + `busy_timeout` + `BEGIN IMMEDIATE` for every writing transaction).
- [ ] No lock or DB transaction is held across network or disk I/O (reserve → work → commit/release; leases on `pending` reservations).
- [ ] Idempotency: 400 missing key, 409 in flight, stored response replayed for completed duplicates, 422 on payload mismatch, key released on failure, keys expire (unless the contract says otherwise).
- [ ] `MAX_INGRESS_BYTES` parameterized from config/env and enforced upfront (`Content-Length`) and incrementally per frame before buffering/persisting; caller deletes the spool file returned by `read_bounded_stream` on success.
- [ ] Global active connection limiter (`BoundedSemaphore` / `Semaphore`) and fast-reject `503`/`429` on pool saturation.
- [ ] Multi-process OS-level IPC slot limiter (`fcntl.flock` / `msvcrt.locking`) when coordinating across multiple OS processes.
- [ ] Explicit OS socket backlog configured before binding.
- [ ] Monotonic dual deadlines (`timeout = max(0.0, deadline - time.monotonic())`) enforced at the protocol/transport ingress boundary across both header and body reads.
- [ ] Outbound remote calls set explicit connect/read timeouts within the caller's deadline and retry at one layer only with capped backoff, jitter, and a retry budget.
- [ ] `asyncio.CancelledError` is always re-raised after `finally` cleanup (spool files closed/deleted, reservations released).
- [ ] Graceful SIGTERM shutdown drains in-flight requests within a deadline before closing DB handles and pools.
- [ ] `try/finally` guarantees connection, timer, and permit cleanup on all paths (verified by post-attack benign recovery).
- [ ] No empty `catch` / `except` blocks in test or production code.

---

## Completion Protocol (mandatory before saying "done")

A task touched by this skill is not done until it has been **run and attacked**, and the evidence is shown.

1. **Run the probe** against the real server, not a mock:
   ```bash
   pip install psutil   # enables the RSS and open-file checks
   python scripts/bounds_probe.py --launch "python -m uvicorn <module>:app --workers 2 --port {port}" \
       --cwd <service dir> --spool-dir <service dir>/spool --db <service dir>/<db file> \
       --duplicate-policy replay --max-bytes <cap> --deadline <seconds> --json probe_report.json
   ```
   Use `--duplicate-policy conflict` only if the contract requires `409` for every duplicate. Set `--max-bytes`/`--deadline` to the values the service actually enforces.
2. **Paste the probe output verbatim**, including the `sha256=` line and the final `exit N` line. Exit `0` = all checks passed. `1` = something failed. `2` = server never came up. `3` = checks were skipped (say which and why; a skip is not a pass).
3. **If anything failed, fix the application code and re-run.** Report each failed run too; do not show only the last green one.
4. **Harness rule (not negotiable):** never edit `bounds_probe.py`, the tests, or the limits to make a target pass. Never mock the thing under test, special-case probe requests, or add retries that hide a server fault. If the probe itself looks wrong, stop and say so with the evidence instead of changing it.
5. **List what was not verified:** checks you skipped, platforms you did not run on, limits the probe does not cover (outbound calls, graceful shutdown, non-body inputs). Note that `bounds_probe.py` does **not** test Invariant 5 or Invariant 6, so list them under "not verified" unless you ran a specific test for them and pasted the output.
