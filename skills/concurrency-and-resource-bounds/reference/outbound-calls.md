# Outbound Calls: Timeouts, Retries, and Budgets

Every remote call (HTTP, DB, queue, DNS) needs explicit connect and read timeouts that fit inside the caller's remaining monotonic deadline. Retry at **one layer** only (3 layers × 3 tries = 27 calls), with capped exponential backoff, jitter, a retry budget (e.g., max 3 attempts per request and <10% per-client retry ratio, or an AWS-style token bucket), and an idempotency key for non-idempotent operations.

Python `requests` has no default timeout: without `timeout=` a call can hang for minutes or more. Its read timeout is **per read** (time between bytes from the server), and neither timeout is a wall-clock limit. A server that trickles one byte just under the read timeout can hold the call far past your deadline.

The example below enforces the deadline while reading the **body** (`stream=True`, then `resp.raw.read1()` with a deadline check after each read). It still cannot stop a server that trickles the **status line and headers**: that phase is bounded only by the per-read timeout, so worst case is roughly `read_timeout` × header bytes. When you need a hard wall-clock bound over the whole exchange, use an async client inside `asyncio.timeout()` (for example `httpx.AsyncClient` or `aiohttp`), or run the call in a worker you can abandon.

## Python Example (`requests`)

```python
import contextlib
import random
import time
import requests
import urllib3

MAX_ATTEMPTS = 3
BASE_DELAY_S = 0.1
MAX_DELAY_S = 2.0
MAX_RESPONSE_BYTES = 10 * 1024 * 1024

def call_with_budget(url: str, *, payload: dict, idempotency_key: str,
                     deadline: float, retry_budget) -> tuple[int, bytes]:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Caller deadline exhausted")

        connect_timeout = min(1.0, remaining)
        read_timeout = min(5.0, remaining)

        try:
            with contextlib.closing(
                requests.post(
                    url,
                    json=payload,
                    headers={"Idempotency-Key": idempotency_key},
                    timeout=(connect_timeout, read_timeout),
                    stream=True,  # read the body ourselves so the deadline applies
                )
            ) as resp:
                if resp.status_code < 500 and resp.status_code != 429:
                    body = bytearray()
                    while True:
                        # read1 returns as soon as any bytes arrive (urllib3 2.x;
                        # checked on 2.8.0). iter_content() blocks until its
                        # chunk is full, so it would ignore the deadline.
                        chunk = resp.raw.read1(64 * 1024, decode_content=True)
                        if not chunk:
                            break
                        if time.monotonic() >= deadline:
                            raise TimeoutError("Caller deadline exhausted while reading body")
                        body += chunk
                        if len(body) > MAX_RESPONSE_BYTES:
                            raise ValueError("Response body over MAX_RESPONSE_BYTES")
                    return resp.status_code, bytes(body)
        except (
            requests.Timeout,
            requests.ConnectionError,
            urllib3.exceptions.ReadTimeoutError,
            urllib3.exceptions.ProtocolError,
        ):
            pass

        if attempt == MAX_ATTEMPTS or not retry_budget.try_consume():
            raise RuntimeError("Outbound call failed within retry budget")

        cap = min(MAX_DELAY_S, BASE_DELAY_S * (2 ** (attempt - 1)))
        delay = random.uniform(0.0, cap)  # full jitter
        if time.monotonic() + delay >= deadline:
            raise TimeoutError("Caller deadline exhausted before retry")
        time.sleep(delay)
```

What this example does **not** do: honour `Retry-After` on `429`/`503`, or return the last error response to the caller (it raises instead). Add those if your contract needs them.

The "3 layers × 3 tries = 27 calls" figure is plain arithmetic (3³). The AWS article's own example is 5 layers × 3 tries = 243×.

## Sources (checked 2026-12-10)

- Google SRE book, "Handling Overload" (per-request budget of up to 3 attempts; per-client retry ratio below 10%; retry only at the layer directly above): `https://sre.google/sre-book/handling-overload/`
- AWS, "Timeouts, retries, and backoff with jitter" (single retry layer, token bucket, jitter): `https://builder.aws.com/content/3EumjoZascWd1oZiEgL8ORlv3qE/timeouts-retries-and-backoff-with-jitter`
- `requests` timeouts (no default; read timeout is between bytes; not wall-clock): `https://requests.readthedocs.io/en/latest/user/advanced/#timeouts`
