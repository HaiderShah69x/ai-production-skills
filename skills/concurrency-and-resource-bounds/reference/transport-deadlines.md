# Transport Deadlines, Connection Pools & Ingress Boundary

## Configuration & Pool Bounding (Invariant 3)

Parameterize concurrency and timeout bounds from environment variables or CLI configuration:

```python
MAX_CONCURRENCY           = int(os.getenv("MAX_CONCURRENCY", DEFAULT_POOL_LIMIT))
SOCKET_BACKLOG            = int(os.getenv("SOCKET_BACKLOG", DEFAULT_BACKLOG))
TRANSPORT_READ_DEADLINE   = float(os.getenv("TRANSPORT_READ_DEADLINE", DEFAULT_READ_DEADLINE))
ABSOLUTE_REQUEST_DEADLINE = float(os.getenv("ABSOLUTE_REQUEST_DEADLINE", DEFAULT_ABS_DEADLINE))
```

- **Global Connection Pool Bounding & Fail-Fast Backpressure:** Enforce `MAX_CONCURRENCY` with a bounded semaphore (`threading.BoundedSemaphore` / `asyncio.Semaphore`). When saturated beyond a short acquisition timeout, reject immediately with `503 Service Unavailable` (`Connection: close`) and close cleanly (`429 Too Many Requests` is only for per-client limits).
- **Architectural Boundary:**
  - *Single-Process Thread Semaphores:* Manage active worker pool limits within a single process address space.
  - *Multi-Process IPC Slot Bounding:* Coordinate global concurrency across OS server processes using OS-level file-lock token buckets (`fcntl.flock` on POSIX / `msvcrt.locking` on Windows).
  - *OS Socket Backlogs:* Configure the socket listen backlog prior to `bind()`/`listen()`.

## Monotonic Dual Deadlines (Header + Body)

Use `time.monotonic()` to enforce both a per-read idle deadline (`TRANSPORT_READ_DEADLINE`) and an absolute cumulative request deadline (`ABSOLUTE_REQUEST_DEADLINE`) across both header ingestion and body streaming to defeat Slowloris attacks:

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

- **Guarantee resource release:** Use `try/finally` / `defer` / RAII so socket descriptors, timers, and pool permits are reclaimed on normal exit, timeout, and exception paths.
- **Handle resets cleanly:** Catch `ConnectionResetError`, `BrokenPipeError`, and `OSError` without crashing worker threads.

### Protocol / Transport Ingress Boundary Rule

Enforce deadlines at the protocol/transport ingress boundary before request-body parsing begins; application-level timeouts cannot unblock sockets hung during connection or header parsing.

- Application-level handler timeouts only guard execution after request headers are completely parsed and dispatched.
- Transport listeners or server runtimes must enforce bounded header-read and idle-connection deadlines directly on the socket/protocol layer, and reject saturated queues with explicit HTTP `503` rather than silent stalls.

## Single-Thread Deadline Reader (Observed on Windows, Python 3.14.0)

- **Enforce the total request deadline in the thread that owns the socket:** Wrap the raw reader so every receive sets the socket timeout to `min(per_read_timeout, remaining_deadline)` and raises `TimeoutError` once the deadline has passed. Per-read timeouts alone do not bound a slow header drip (observed `12.69s` against a `4s` deadline in an intermediate variant of `fixtures/hardened_app.py` that used only per-read timeouts on Windows, Python 3.14.0 — not in the final version).
- **Never `shutdown()` or `close()` a socket from a timer or other thread while the handler thread uses it:** Doing so crashed the process (observed on Windows, Python 3.14.0) in 7 of 30 runs; moving the deadline into the owning thread gave 0 of 30 crashes.

```python
import io, socket, time


class DeadlineRawReader(io.RawIOBase):
    def __init__(self, sock: socket.socket, start: float, total: float, per_read: float) -> None:
        self.sock = sock
        self.start = start
        self.total = total
        self.per_read = per_read

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        remaining = self.total - (time.monotonic() - self.start)
        if remaining <= 0:
            raise TimeoutError("Absolute request deadline exceeded")
        self.sock.settimeout(max(0.01, min(self.per_read, remaining)))
        return self.sock.recv_into(b)
```
