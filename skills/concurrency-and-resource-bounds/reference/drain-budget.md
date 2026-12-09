# Drain budget after an early 413

When a body exceeds the cap mid-stream, the server keeps reading (and discarding) for a short,
bounded window so the `413` response can reach the client before the connection closes, then
closes the connection no matter what.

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
