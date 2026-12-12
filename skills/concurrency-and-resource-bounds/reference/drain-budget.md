# Drain budget after an early 413

When a body exceeds the cap mid-stream (or upfront on `Content-Length`), send `413` with `Connection: close`, then run the bounded drain (or honor `Expect: 100-continue`), because closing with unread bytes can send an RST and the client may never see the `413` *(recommended by independent review; not yet verified by this repo's tests)*. Stop draining at whichever limit is hit first, then close the connection.

Two settings, both read from configuration:

| Setting | Meaning |
|---|---|
| `DRAIN_MAX_BYTES` | Most bytes the server will read and discard after deciding to reject |
| `DRAIN_MAX_SECONDS` | Most time it will spend doing that |

Stop at whichever limit is hit first, then close the connection.

## Example values (not requirements)

`benchmark/skill01_rebuild/reference_server.py` uses 64 KiB and 0.2 s. These were chosen for one
benchmark on loopback; they are not universal.

## Choosing values

- Bytes: enough to cover what is plausibly already in flight (socket buffers, roughly one TCP
  receive window); small enough that many simultaneous rejected uploads cannot tie up memory or workers.
- Time: about one client round-trip time plus margin. On loopback that is milliseconds; across
  the internet it is closer to hundreds of milliseconds.
- Both must be finite. An unbounded drain lets a client hold a worker after the 413 decision.
- Verify with `scripts/bounds_probe.py --only declared_oversize,chunked_oversize`: both must
  return `413` and leave no partial file behind.
- **Upfront-413 observation** *(measured)*: In `bounds_probe.py` `oversize_declared_fast_send` (declaring 8 MiB, sending 3 MiB fast against a 1 MiB cap), the client recorded `INFO: reset during send (ConnectionResetError: [Errno 104] Connection reset by peer); client read HTTP 413` — the `413` was still readable even when the fast send hit a reset.
