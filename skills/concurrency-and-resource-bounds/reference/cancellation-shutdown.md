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
            await asyncio.shield(release_fn(reservation_id))
```

Use `asyncio.shield` only for a short cleanup step that must finish.

## WRONG Example

Catching `asyncio.CancelledError` and suppressing it (for example, ignoring it or returning a fallback value instead of re-raising) is **WRONG**: it hides cancellation from `asyncio.timeout()` and `TaskGroup`, and leaves spool files, DB handles, and reservations behind.

## Graceful Shutdown (SIGTERM)

On `SIGTERM`:
1. Stop accepting new work.
2. Drain in-flight requests within a **deadline** (with uvicorn: `--timeout-graceful-shutdown`).
3. Close DB handles and pools.

With uvicorn, `--limit-max-requests` recycles workers after N requests to contain slow leaks.

Source: Python asyncio docs (unverified, to be checked in fact gate).
