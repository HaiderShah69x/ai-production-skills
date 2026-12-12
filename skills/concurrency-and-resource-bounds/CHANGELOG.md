# Changelog

## v2.5.0

- **TESTED:** `scripts/bounds_probe.py` (v1.2.0) default `--key-header` is now `Idempotency-Key` (was `X-Idempotency-Key`), so the probe works against apps that follow the skill. `examples/replay_ingest_server.py` uses the same header.
- **TESTED:** new `slow_header_deadline` check (1 byte/s header drip). Fails on `examples/replay_ingest_server.py` under bare uvicorn (no header timeout) and on `fixtures/vulnerable_app.py`; passes on `fixtures/hardened_app.py`. Not yet run by the probe through nginx.
- **TESTED:** new `--header-deadline-at {server,proxy}` option (default `server`). `proxy` reports `slow_header_deadline` as `SKIP` (exit 3, or 0 with `--allow-skip`), for bare uvicorn behind a proxy. The check has **not** been run through nginx.
- **DOC-ONLY:** stopped tracking a server log committed by mistake in v2.4 (`examples/bounds_probe_server_57784.log`) and ignored `*.log` under `examples/`.
- **TESTED:** `bounds_probe.py` v1.2.1: `stream_within_cap_rss` now waits until the server's process count and memory are steady for 2 s before taking its baseline (the 2 MiB limit is unchanged). With the example's second worker started 1 s late, 1.2.0 failed 3 of 3 runs (5.87 to 7.55 MiB) and 1.2.1 passes. It is a heuristic: a worker that starts later than that can still be counted.
- **DOC-ONLY:** removed the unused `fixtures/auth_hardened.db` and `fixtures/auth_vulnerable.db` and the two tracked `.pyc` files.
- **TESTED:** unknown or empty `--only` names now exit 2 (before, they ran nothing and exited 0).
- **DOC-ONLY:** Completion Protocol in `SKILL.md` is now conditional on the endpoint type, with `--only` for partial cases and separate guidance for payment/outbound-only handlers.
- **DOC-ONLY:** `--only` help lists every check; exit code 2 also covers usage errors; noted that the race check runs from one process (multi-process races are not probed) and that `body_of()` does not decode chunked responses.
- **DOC-ONLY:** the `--launch` server log handle is now closed after the run.

## v2.4

- **TESTED:** `scripts/bounds_probe.py` (v1.1.0) — updated `check_disconnect_cleanup` to declare `Content-Length = max_bytes - 1`, send half, and disconnect with `SO_LINGER` (verified failing on a spool-leaking canary and passing on both `~/stack/app.py` and `examples/replay_ingest_server.py`), and split `oversize_declared_fast_send` into an `INFO` check.
- **TESTED:** `reference/platform-limits.md` ("Behind a reverse proxy" — nginx 1.28 / Ubuntu / WSL2 / Python 3.14) — documented measured `client_header_timeout 4s` (1 byte/3 s header drip closed at `4.01 s`, confirmed in nginx access log), `client_body_timeout 4s` (1 byte/3 s body drip not closed by nginx; closed at ~4 s by app deadline), and `client_max_body_size 1m`.
- **DOC-ONLY:** `reference/platform-limits.md` — documented `proxy_request_buffering off;` and that completed spool files must be cleaned up by the consumer.
- **TESTED:** `reference/drain-budget.md` — added the measured upfront-413 `oversize_declared_fast_send` observation (`INFO: reset during send ...; client read HTTP 413`).
- **DOC-ONLY:** `SKILL.md` — bumped `metadata.version` to `2.4.0` and linked to the reverse proxy notes in `reference/platform-limits.md`.

## v2.3 (unreleased)

- **TESTED:** `read_bounded_stream` (`SKILL.md`, `tests/p1_gate/check_spool.py`) — replaced `isdigit()` with `re.fullmatch(r"[0-9]{1,19}", ...)` so Unicode digits (`"²"`, `"١٢"`) return `HttpError 400`.
- **TESTED:** `call_with_budget` (`reference/outbound-calls.md`, `tests/p1_gate/check_outbound.py`) — catch `urllib3.exceptions.ReadTimeoutError` and `ProtocolError` around body reads, always close responses with `contextlib.closing`, and remove `resp._content` mutation; verified with `/reset-body` mid-body reset and zero leaked responses.
- **DOC-ONLY:** Added rule in `SKILL.md` to reject multiple/conflicting `Content-Length` headers and `Content-Length` together with `Transfer-Encoding` (`400`) *(not yet verified by this repo's tests)*.
- **DOC-ONLY:** Updated `SKILL.md` frontmatter `compatibility` to state Python 3.10+ (`bounds_probe.py`), Python 3.11+ (`asyncio.timeout`, `TaskGroup`), and that examples/tests are Python-only.
- **DOC-ONLY:** Updated Invariant 4 table heading in `SKILL.md` to reference IETF `draft-ietf-httpapi-idempotency-key-header` (work in progress), marked `422` as from the draft (Stripe returns `400`), and marked failure-release as this skill's own policy (Stripe replays stored failures).
- **DOC-ONLY:** Updated early-413 guidance (`SKILL.md`, `reference/drain-budget.md`) to send `413` with `Connection: close` then run bounded drain (or honor `Expect: 100-continue`) to avoid RST hiding the `413` *(not yet verified by this repo's tests)*.
- **DOC-ONLY:** Clarified status code and DNS timeout rules (`SKILL.md`, `reference/sqlite-idempotency.md`, `reference/transport-deadlines.md`): `503` for global saturation, `429` only for per-client limits; connect/read timeouts do not cover DNS resolution in Python.
- **TESTED (in-memory model, not a real service):** Idempotency `unknown` state + `fence` tokens (`SKILL.md`, `reference/sqlite-idempotency.md`, `tests/p1_gate/check_idempotency.py`) — persist `external_started` and derived `downstream_key` before external calls, keep `unknown` keys instead of releasing on post-external failure, reconcile with the same downstream key (or return `409` `outcome unknown`), increment/check `fence` on lease reclaims and transitions (`rowcount == 1`), and exempt `unknown` keys from expiry reaping until reconciled.
