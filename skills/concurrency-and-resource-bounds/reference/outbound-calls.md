# Outbound Calls: Timeouts, Retries, and Budgets

Every remote call (HTTP, DB, queue, DNS) needs explicit connect and read timeouts that fit inside the caller's remaining monotonic deadline. Retry at **one layer** only (3 layers × 3 tries = 27 calls), with capped exponential backoff, jitter, a retry budget (e.g., max 3 attempts per request and <10% per-client retry ratio, or an AWS-style token bucket), and an idempotency key for non-idempotent operations.

Python `requests` has no default timeout and can hang forever if `timeout` is omitted. Note that `requests`'s read timeout is per-read (between received bytes), not a total request timeout.

## Python Example (`requests`)

```python
import random
import time
import requests

MAX_ATTEMPTS = 3
BASE_DELAY_S = 0.1
MAX_DELAY_S = 2.0

def call_with_budget(url: str, *, payload: dict, idempotency_key: str,
                     deadline: float, retry_budget) -> requests.Response:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Caller deadline exhausted")

        connect_timeout = min(1.0, remaining)
        read_timeout = min(5.0, remaining)

        try:
            resp = requests.post(
                url,
                json=payload,
                headers={"Idempotency-Key": idempotency_key},
                timeout=(connect_timeout, read_timeout),
            )
            if resp.status_code < 500 and resp.status_code != 429:
                return resp
        except (requests.Timeout, requests.ConnectionError):
            pass

        if attempt == MAX_ATTEMPTS or not retry_budget.try_consume():
            raise RuntimeError("Outbound call failed within retry budget")

        cap = min(MAX_DELAY_S, BASE_DELAY_S * (2 ** (attempt - 1)))
        delay = random.uniform(0.0, cap)  # full jitter
        if time.monotonic() + delay >= deadline:
            raise TimeoutError("Caller deadline exhausted before retry")
        time.sleep(delay)
```

## Sources

- `https://builder.aws.com/content/3EumjoZascWd1oZiEgL8ORlv3qE/timeouts-retries-and-backoff-with-jitter`
