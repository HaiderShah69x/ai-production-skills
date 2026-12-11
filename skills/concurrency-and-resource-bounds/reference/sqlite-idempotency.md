# Atomic State Mutations & Idempotency Details

## Multi-Process & Datastore Atomicity (Invariant 1)

- **Multi-Process OS Concurrency Verification:** In multi-process and multi-worker architectures, concurrency verification must not rely solely on thread-pool simulations. Harnesses should spawn distinct OS processes with separate PIDs that each independently establish raw TCP loopback socket connections to exercise kernel TCP backlog contention and datastore lock contention.
- **Process-local mutexes:** In-memory synchronization primitives (`threading.Lock()`, `sync.Mutex`, Java `synchronized`) only guard threads inside a single address space; concurrent OS processes bypass them completely.
- **Database-level atomic conditional updates:**
  ```sql
  UPDATE ledger_entities
  SET available_units = available_units - 1,
      consumed_units  = consumed_units + 1
  WHERE id = :entity_id AND available_units > 0;
  ```
  Inspect the affected row count (`rowcount == 1` confirms reservation; `rowcount == 0` signals exhaustion). Alternatively, use strict transactional isolation (`BEGIN IMMEDIATE`, `SELECT ... FOR UPDATE` under `SERIALIZABLE` or `REPEATABLE READ`) or distributed lock managers with explicit leases.
- **SQLite Concurrency Requirements:** Configure SQLite with `PRAGMA journal_mode=WAL;` and a non-zero `PRAGMA busy_timeout=<ms>;`, and start every transaction that may write with `BEGIN IMMEDIATE`. WAL + `busy_timeout` alone is not enough: a deferred transaction that reads first and then writes cannot upgrade its lock once another connection has committed, and fails with `SQLITE_BUSY` immediately without waiting for the busy timeout. `BEGIN IMMEDIATE` takes the write lock up front so the busy timeout applies. Map a lock timeout that still occurs to `503` + `Retry-After`, never `500`.
- **Explicit Worker Rejection Signals:** Map `cursor.rowcount == 0` to a deterministic rejection (`409 Conflict` or domain `False`), and catch datastore contention exceptions as structured transient backoff responses (`503` Service Unavailable; `429` is only for per-client limits).
- **Reserve → Work → Commit or Release (with Fencing):**
  1. **Reserve** in a short atomic transaction: write a durable `pending` record (with `owner`, `fence = 1`, `locked_at`, and `external_started = 0`) and commit immediately.
  2. **Work** outside any transaction or lock: before any external call, persist `external_started = 1` and a stable derived `downstream_key = hash(user_id, endpoint, key)` (guarded by `WHERE owner=? AND fence=?`, `rowcount == 1`); abort if the fence is stale.
  3. **Commit or handle failure** in a second short atomic transaction (guarded by `WHERE owner=? AND fence=?`, `rowcount == 1`): mark `completed` on success; on failure/timeout/cancel, release (`DELETE`) the key **only** if `external_started == 0`, otherwise transition to `unknown` and keep the key.
  Give reservations a lease (`locked_at` + deadline + grace). On reclaim, increment `fence = fence + 1`; a stale worker whose `fence` no longer matches is rejected (`rowcount == 0`) before calling downstream or committing.

## Idempotency Key Storage & Lifecycle (Invariant 4)

- **Store per key:** state (`pending`/`completed`/`unknown`), `owner`, `fence`, `locked_at`, `external_started`, `downstream_key`, a request fingerprint (e.g. SHA-256 of method + path + body), and the response status and body.
- **Ambiguous (`unknown`) retries:** A retry on an `unknown` key must **never** generate a new downstream key; either reconcile with the downstream using the stored `downstream_key` or return `409` (`outcome unknown`).
- **Scope keys** to the caller (unique on `(user_id, key)`) in multi-user APIs so users cannot collide or probe each other's keys.
- **Atomic commit:** Commit the mutation and the key's `completed` state in the same atomic transaction so either both commit or neither does.
- **Expire keys** after a documented window (e.g. 24–72 h) with a background reaper; never treat the key table as a permanent log, and never expire `unknown` keys until reconciled.
- **Duplicate policy is a contract choice:** Some contracts (e.g. `benchmark/skill01_rebuild/CONTRACT.md`, v1) require `409` for every duplicate instead of replay. Follow the contract given; if none is given, replay completed duplicates.
