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
- **Reserve → Work → Commit or Release:**
  1. **Reserve** in a short atomic transaction: write a durable `pending` record (with owner id and timestamp) and commit immediately.
  2. **Work** outside any transaction or lock: stream to disk, call external APIs (passing a derived idempotency key).
  3. **Commit or release** in a second short atomic transaction: mark `completed` (only if still owned), or delete/undo on failure, timeout, or disconnect (in `finally`).
  Give reservations a lease (`locked_at` + deadline + grace) so another request can reclaim abandoned `pending` rows after a worker crash.

## Idempotency Key Storage & Lifecycle (Invariant 4)

- **Store per key:** state (`pending`/`completed`), owner id, `locked_at`, a request fingerprint (e.g. SHA-256 of method + path + body), and the response status and body.
- **Scope keys** to the caller (unique on `(user_id, key)`) in multi-user APIs so users cannot collide or probe each other's keys.
- **Atomic commit:** Commit the mutation and the key's `completed` state in the same atomic transaction so either both commit or neither does.
- **Expire keys** after a documented window (e.g. 24–72 h) with a background reaper; never treat the key table as a permanent log.
- **Duplicate policy is a contract choice:** Some contracts (e.g. `benchmark/skill01_rebuild/CONTRACT.md`, v1) require `409` for every duplicate instead of replay. Follow the contract given; if none is given, replay completed duplicates.
