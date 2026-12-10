# Cancellation and Graceful Shutdown

## Correct Example (catch, clean up, `raise`)

Use `asyncio.timeout()` and `asyncio.TaskGroup` for structured deadlines and child tasks, clean up spool files and Invariant 1 reservations in `finally`, and always re-raise `asyncio.CancelledError`:

`asyncio.timeout()` raises `TimeoutError`, not `CancelledError`, so cleanup must not depend on catching `CancelledError`.

`asyncio.timeout` and `TaskGroup` need Python 3.11+.

```python
import asyncio
import os

async def handle_upload(spool_path: str, reservation_id: str, release_fn):
    spool = open(spool_path, "wb")
    completed = False
    try:
        async with asyncio.timeout(10.0):
            async with asyncio.TaskGroup() as tg:
                tg.create_task(stream_to_spool(spool))
        completed = True
    except asyncio.CancelledError:
        raise
    finally:
        spool.close()
        if not completed:
            if os.path.exists(spool_path):
                os.unlink(spool_path)
            # Keep a reference: the event loop holds tasks only weakly.
            release = asyncio.ensure_future(release_fn(reservation_id))
            await asyncio.shield(release)
```

On success the reservation is **not** released here: the caller commits it (Invariant 1, reserve → work → commit).

Behaviour checked on Python 3.13 (`tests/p1_gate/check_cancellation.py`):

| Path | Caller sees | Spool deleted | Reservation released |
|---|---|---|---|
| Success | returns | no (caller owns it) | no (caller commits) |
| Outer `task.cancel()` | `CancelledError` | yes | yes |
| `asyncio.timeout` expires | `TimeoutError` | yes | yes |
| Child task raises | `ExceptionGroup` (catch with `except*`) | yes | yes |
| Cancelled twice | `CancelledError` | yes | yes (shielded task still finishes) |

Use `asyncio.shield` only for a short cleanup step that must finish. If the task is cancelled again while awaiting the shield, the `await` still raises `CancelledError`; the shielded task keeps running only while the event loop keeps running.

## WRONG Example

Catching `asyncio.CancelledError` and suppressing it (for example, ignoring it or returning a fallback value instead of re-raising) is **WRONG**: it hides cancellation from `asyncio.timeout()` and `TaskGroup`, and leaves spool files, DB handles, and reservations behind.

## Graceful Shutdown (SIGTERM)

On `SIGTERM`:
1. Stop accepting new work.
2. Drain in-flight requests within a **deadline** (with uvicorn: `--timeout-graceful-shutdown`, which has no default, so set it).
3. Close DB handles and pools.

With uvicorn, `--limit-max-requests` makes a process exit after N requests; it only "recycles" when `--workers` or a process manager restarts it.

Sources (checked 2026-12-10):
- `https://docs.python.org/3/library/asyncio-task.html` (task cancellation: propagate `CancelledError` after cleanup; `TaskGroup` and `timeout()` use cancellation internally; `timeout()` turns it into `TimeoutError`; `shield()` caveats; `TaskGroup` added in 3.11)
- uvicorn `--timeout-graceful-shutdown`, `--limit-max-requests`: `https://raw.githubusercontent.com/encode/uvicorn/master/docs/settings.md`
