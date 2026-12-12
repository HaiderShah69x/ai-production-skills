---
name: concurrency-and-resource-bounds
description: >-
  Enforces atomic shared-state mutations, bounded streaming request-body
  ingress, monotonic network deadlines, idempotency keys, outbound call
  budgets, and cancellation cleanup. Use when implementing or reviewing HTTP/API
  handlers that ingest request bodies, mutate shared state under concurrency,
  require idempotency keys, or call external services.
compatibility: "Python 3.10+ for scripts/bounds_probe.py; async guidance (asyncio.timeout, TaskGroup) requires Python 3.11+. Examples and tests are Python only (ASGI/stdlib); principles are language neutral but unverified elsewhere."
metadata:
  version: "2.5.0"
  supersedes: "v1.0 (frozen 2026-11-29), kept unchanged at benchmark/skill01_rebuild/SKILL_v1_frozen.md. Published Skill 01 results apply to v1 only."
---

# Concurrency and Resource Bounds

## Core Objective

Prevent silent production failures from:
1. **Data-loss race conditions** — lost updates, double-spend, quota bypasses from non-atomic check-then-act sequences.
2. **Unconstrained resource consumption** — OOM crashes from unbounded reads, and hung sockets or workers from missing deadlines, retries, or cleanup.

## Use the Platform First

Configure built-in limits at the outermost layer first (proxy, then app server, then framework) before writing custom code.
- Write hand-rolled limiters only for gaps the platform does not cover, and explain the gap in a comment.
- **Never** subclass or monkey-patch private server internals such as uvicorn's `H11Protocol` (breaks on upgrades).
- Pin dependency versions and upgrade promptly on security advisories. See [reference/platform-limits.md](reference/platform-limits.md) (including the "Behind a reverse proxy" nginx notes).

## Invariant 1 — Atomic Check-and-Act

### Rule
Every read-modify-write on shared mutable state **must** be atomic from the perspective of concurrent callers.

### Requirements
- **Forbid process-local mutexes in multi-process topologies** (`threading.Lock`, `sync.Mutex`, `synchronized`) as the sole control; **forbid non-atomic check-then-update**.
- **Enforce atomic conditional updates** in the datastore (`UPDATE ... WHERE available_units > 0` with `rowcount == 1`), or strict transactional isolation (`BEGIN IMMEDIATE`, `SELECT ... FOR UPDATE`). Concurrency tests **must not** rely solely on thread-pool simulations in multi-process architectures.
- **SQLite:** Must use `PRAGMA journal_mode=WAL;`, non-zero `PRAGMA busy_timeout=<ms>;`, and `BEGIN IMMEDIATE` on every transaction that may write; map lock timeouts to `503` + `Retry-After`, never `500`.
- **Rejections:** Failed reservations (`rowcount == 0`) **MUST** return a deterministic rejection (`409` or `False`), never unhandled crashes.
- **Reserve → work → commit or release:** Never hold a lock or DB transaction across network or disk I/O; give `pending` reservations a lease. See [reference/sqlite-idempotency.md](reference/sqlite-idempotency.md).

## Invariant 2 — Strict Ingress Resource Bounds

### Rule
No handler may read an unbounded amount of client-supplied data into memory.

### Requirements
- **Parameterize `MAX_INGRESS_BYTES` and `STREAM_CHUNK_BYTES`** from config/env. **Forbid unbounded `.read()` / `ioutil.ReadAll` / `body.text()`** calls without an enforced size cap.
- **Reject upfront:** If `Content-Length > MAX_INGRESS_BYTES`, send HTTP `413` with `Connection: close`, then run the bounded drain (or honor `Expect: 100-continue`), because closing with unread bytes can send an RST and the client may never see the `413` *(recommended by independent review; not yet verified by this repo's tests)*. Reject multiple or conflicting `Content-Length` headers and `Content-Length` together with `Transfer-Encoding` (`400`) *(recommended by independent review; not yet verified by this repo's tests)*.
- **Stream with running byte count:** Maintain `bytes_read <= MAX_INGRESS_BYTES` **BEFORE** buffering or writing each frame, spooling frames to a temp file (`tempfile.NamedTemporaryFile(dir=SPOOL_DIR, delete=False)`) rather than RAM. Always close and delete the spool file in `finally` unless completed; the caller must delete it on success.
- **Bounded drain on early 413:** Consume in-flight chunks in constant memory under `DRAIN_MAX_BYTES` and `DRAIN_MAX_SECONDS` (whichever hits first), then close (`Connection: close`). Unbounded draining is a DoS vector, so the drain deadline is non-negotiable. See [reference/drain-budget.md](reference/drain-budget.md).

### Canonical Pattern (pseudo-code)

```python
MAX_INGRESS_BYTES  = int(os.getenv("MAX_INGRESS_BYTES", DEFAULT_MAX_INGRESS_BYTES))
STREAM_CHUNK_BYTES = int(os.getenv("STREAM_CHUNK_BYTES", DEFAULT_STREAM_CHUNK_BYTES))

def read_bounded_stream(stream, declared_length=None):
    if declared_length is not None:
        if not re.fullmatch(r"[0-9]{1,19}", str(declared_length)):  # "abc", "-5", "1,2", "²", "١٢" -> 400
            raise HttpError(400, "Bad Content-Length", headers={"Connection": "close"})
        if int(declared_length) > MAX_INGRESS_BYTES:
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

## Invariant 3 — Bounded Socket Lifecycles, Connection Pools & Monotonic Deadlines

### Rule
Every network connection — inbound or outbound — must have explicit monotonic deadlines, global pool capacity bounds, and must be released on disconnect, idle timeout, or cumulative deadline breach.

### Requirements
- **Pool bounding & backpressure:** Enforce `MAX_CONCURRENCY` via bounded semaphore (`503` + `Connection: close` for global saturation; `429` only for per-client limits), IPC slot guards across processes, and explicit `SOCKET_BACKLOG`.
- **Monotonic dual deadlines:** Enforce `TRANSPORT_READ_DEADLINE` (per-read idle) and `ABSOLUTE_REQUEST_DEADLINE` (cumulative via `time.monotonic()`) at the protocol/transport ingress boundary across both headers and body.
- **Resource release:** Always reclaim sockets, timers, and permits in `try/finally`, and handle `ConnectionResetError`, `BrokenPipeError`, and `OSError` cleanly. See [reference/transport-deadlines.md](reference/transport-deadlines.md).
- **Owning-thread deadline enforcement:** Enforce the total request deadline in the thread that owns the socket (never `shutdown()`/`close()` from a timer thread) by wrapping the raw reader so every receive bounds `remaining_deadline`; see [reference/transport-deadlines.md](reference/transport-deadlines.md).

## Invariant 4 — Mutation Idempotency & Replay Resistance

### Rule
State-mutating endpoints must accept an idempotency key so a network retry never applies the mutation twice, and a retrying client gets the **original result** back.

### Required behavior (IETF `draft-ietf-httpapi-idempotency-key-header`, work in progress; semantics may change)

| Situation | Response |
|---|---|
| Key missing on an endpoint that requires it | `400` |
| Key never seen | Process normally (reserve → work → commit, Invariant 1) |
| Same key, original request **still in flight** | `409` (client retries later) |
| Same key, original **completed**, same payload | Replay the stored status code and body; do not re-run the mutation |
| Same key, **different payload** (fingerprint mismatch) | `422` *(from IETF draft; Stripe returns `400`)* |
| Same key, ambiguous outcome (`unknown` after external call started) | Reconcile using the same derived downstream key, or return `409` (`outcome unknown`); never issue a new downstream key |
| Original failed before any external side effect | Key is released; a retry processes normally *(this skill's own policy; Stripe replays stored failures)* |

### Requirements
- Store state (`pending`/`completed`/`unknown`), owner id, monotonic `fence` token, `locked_at`, `external_started`, derived `downstream_key` (`hash(user_id, endpoint, key)`), request fingerprint, and response; scope keys to `(user_id, key)`; increment `fence` on lease reclaim and guard every transition with `WHERE owner=? AND fence=?` (`rowcount == 1`); expire keys with a reaper; follow contract-specific duplicate policy (`409` if required). See [reference/sqlite-idempotency.md](reference/sqlite-idempotency.md).

## Invariant 5 — Outbound Calls: Timeouts, Retries and Budgets

### Rule
Every outbound remote call (HTTP, DB, queue, DNS) must have explicit connect and read timeouts bounded by the caller's remaining deadline, and retries must be bounded by a single-layer retry budget.

### Requirements
- Set explicit connect and read timeouts on every remote call (`requests` has no default timeout and can hang forever; connect/read timeouts do **not** cover DNS resolution in Python); clamp timeouts to Invariant 3's remaining monotonic deadline. A per-read timeout is **not** a deadline: a server trickling bytes can outlast it, so check the deadline while reading the body.
- Retry at **one layer** only (stacked retries multiply: 3 layers × 3 tries = 27 calls), using capped exponential backoff with **jitter** and a **retry budget** (Google SRE: 3 attempts, <10% retry ratio; AWS: token bucket).
- Retry only idempotent operations, or send an idempotency key tied to Invariant 4's key. See [reference/outbound-calls.md](reference/outbound-calls.md).

## Invariant 6 — Cancellation and Graceful Shutdown

### Rule
Never swallow `asyncio.CancelledError`, always release resources on cancellation and disconnect, and drain in-flight work within a bounded deadline on shutdown.

### Requirements
- **Propagate cancellation:** Never swallow `asyncio.CancelledError`; if caught to clean up, always re-raise it.
- **Cleanup in `finally`:** Close/delete spool files and release Invariant 1 reservations in `finally`; use `asyncio.shield` only for short cleanup steps that must finish.
- **Structured concurrency & SIGTERM:** Use `asyncio.timeout()` and `TaskGroup`. On `SIGTERM`, stop accepting new work, drain in-flight requests within a **deadline** (`--timeout-graceful-shutdown`), then close DB handles and pools (`--limit-max-requests` contains slow leaks). See [reference/cancellation-shutdown.md](reference/cancellation-shutdown.md).

## Checklist (apply before marking a task complete)

See [reference/verification.md](reference/verification.md) for the required failure and recovery tests.

- [ ] Platform limits configured at the outermost layer first (proxy, app server, framework) before any custom limit.
- [ ] All shared-state mutations are atomic (DB conditional `UPDATE`, or SQLite `WAL` + `busy_timeout` + `BEGIN IMMEDIATE` for every writing transaction).
- [ ] No lock or DB transaction held across network or disk I/O (reserve → work → commit/release; leases on `pending` reservations).
- [ ] Idempotency: 400 missing key, 409 in flight, stored response replayed for completed duplicates, 422 on payload mismatch, key released on failure, keys expire (unless contract says otherwise).
- [ ] `MAX_INGRESS_BYTES` parameterized from config/env and enforced upfront (`Content-Length`) and incrementally per frame to a spool file; caller deletes the spool file returned by `read_bounded_stream` on success.
- [ ] Global active connection limiter (`BoundedSemaphore`/`Semaphore`), multi-process IPC slot limiter (`fcntl.flock`/`msvcrt.locking`), explicit `SOCKET_BACKLOG`, and `503` on global saturation (`429` only for per-client limits).
- [ ] Monotonic dual deadlines (`timeout = max(0.0, deadline - time.monotonic())`) enforced at the transport ingress boundary across header and body reads.
- [ ] Outbound remote calls set explicit connect/read timeouts within the caller's deadline and retry at one layer only with capped backoff, jitter, and a retry budget.
- [ ] `asyncio.CancelledError` is always re-raised after `finally` cleanup (spool files closed/deleted, reservations released).
- [ ] Graceful SIGTERM shutdown drains in-flight requests within a deadline before closing DB handles and pools.
- [ ] `try/finally` guarantees resource cleanup on all paths (verified by post-attack benign recovery); no empty `catch`/`except` blocks.

## Completion Protocol (mandatory before saying "done")

A task touched by this skill is not done until it has been **run and attacked**, and the evidence is shown. Pick the case that matches the handler.

**A. Upload / ingest endpoint (accepts a raw request body and an `Idempotency-Key`)**
1. **Run the full probe** against the real server, not a mock:
   ```bash
   pip install psutil
   python scripts/bounds_probe.py --launch "python -m uvicorn <module>:app --workers 2 --port {port}" \
       --cwd <service dir> --spool-dir <service dir>/spool --db <service dir>/<db file> \
       --duplicate-policy replay --max-bytes <cap> --deadline <seconds> --json probe_report.json
   ```
   The probe sends `Idempotency-Key` by default (`--key-header` changes it). Use `--duplicate-policy conflict` only if the contract requires `409` for every duplicate. Set `--max-bytes`/`--deadline` to the values the service actually enforces.
   - **`slow_header_deadline`** needs a header deadline at the proxy or in the server. **Bare uvicorn has no header timeout**, so it needs a proxy (for example nginx `client_header_timeout`) to stop header drips, and app code cannot fix it. Best: probe through the proxy with `--url`. If you probe the app directly and a proxy will enforce the deadline, add `--header-deadline-at proxy`: the check is reported as `SKIP` (exit `3`, or `0` with `--allow-skip`, which also accepts every other skip, so read the summary). That `SKIP` is **not** evidence: verify the proxy config separately and list it under "not verified". Never use the option when no proxy exists. Nothing has yet verified this probe check through nginx.
   - **Partial cases** (for example multipart or JSON bodies, which the probe's raw body checks cannot exercise): run only the checks that apply with `--only` (for example `--only slow_header,slow_body`), say which checks you left out and why, and test the rest yourself.

**B. Payment, outbound-only or other non-upload handlers**
The probe does **not** cover these. Do not report a probe run as proof. Write and run tests for what applies: a repeated key (also after a kill and restart) causes one side effect; a downstream that stalls, trickles or fails is cut off within the deadline with a bounded number of calls; other requests are still served meanwhile. `--only slow_header` can still check the server's header deadline.

**For every case**
2. **Paste the output verbatim**, including `sha256=` and `exit N` (`0` = pass, `1` = fail, `2` = usage error or server failed to start, `3` = skipped — not a pass).
3. **If anything failed, fix the application code or deployment and re-run.** Report each failed run too; do not show only the last green one.
4. **Harness rule (not negotiable):** never edit `bounds_probe.py`, the tests, or the limits to make a target pass. Never mock the thing under test, special-case probe requests, or add retries that hide a server fault. If the probe itself looks wrong, stop and say so with the evidence instead of changing it.
5. **List what was not verified:** skipped or omitted checks, untested platforms, and limits the probe does not cover. `bounds_probe.py` does **not** test Invariant 5 or Invariant 6, so list them under "not verified" unless you ran a specific test for them and pasted the output. Its race check sends from one process; multi-process client races are not probed yet.
