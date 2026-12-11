# Changelog

## v2.3 (unreleased)

- **TESTED:** `read_bounded_stream` (`SKILL.md`, `tests/p1_gate/check_spool.py`) — replaced `isdigit()` with `re.fullmatch(r"[0-9]{1,19}", ...)` so Unicode digits (`"²"`, `"١٢"`) return `HttpError 400`.
- **TESTED:** `call_with_budget` (`reference/outbound-calls.md`, `tests/p1_gate/check_outbound.py`) — catch `urllib3.exceptions.ReadTimeoutError` and `ProtocolError` around body reads, always close responses with `contextlib.closing`, and remove `resp._content` mutation; verified with `/reset-body` mid-body reset and zero leaked responses.
- **DOC-ONLY:** Added rule in `SKILL.md` to reject multiple/conflicting `Content-Length` headers and `Content-Length` together with `Transfer-Encoding` (`400`) *(not yet verified by this repo's tests)*.
- **DOC-ONLY:** Updated `SKILL.md` frontmatter `compatibility` to state Python 3.10+ (`bounds_probe.py`), Python 3.11+ (`asyncio.timeout`, `TaskGroup`), and that examples/tests are Python-only.
- **DOC-ONLY:** Updated Invariant 4 table heading in `SKILL.md` to reference IETF `draft-ietf-httpapi-idempotency-key-header` (work in progress), marked `422` as from the draft (Stripe returns `400`), and marked failure-release as this skill's own policy (Stripe replays stored failures).
- **DOC-ONLY:** Updated early-413 guidance (`SKILL.md`, `reference/drain-budget.md`) to send `413` with `Connection: close` then run bounded drain (or honor `Expect: 100-continue`) to avoid RST hiding the `413` *(not yet verified by this repo's tests)*.
- **DOC-ONLY:** Clarified status code and DNS timeout rules (`SKILL.md`, `reference/sqlite-idempotency.md`, `reference/transport-deadlines.md`): `503` for global saturation, `429` only for per-client limits; connect/read timeouts do not cover DNS resolution in Python.
- **TESTED (in-memory model, not a real service):** Idempotency `unknown` state + `fence` tokens (`SKILL.md`, `reference/sqlite-idempotency.md`, `tests/p1_gate/check_idempotency.py`) — persist `external_started` and derived `downstream_key` before external calls, keep `unknown` keys instead of releasing on post-external failure, reconcile with the same downstream key (or return `409` `outcome unknown`), increment/check `fence` on lease reclaims and transitions (`rowcount == 1`), and exempt `unknown` keys from expiry reaping until reconciled.
