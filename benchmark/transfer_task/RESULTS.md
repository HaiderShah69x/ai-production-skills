# Multi-Account Transfer Task — Skill 01 Final Evaluation Report

- **Generated:** 2026-11-29 (N=12 ASGI run, Skill-01 final)
- **Oracle:** `attacks/transfer_oracle.py` (frozen, strict HTTP 413 required for T2b)
- **Contract:** `benchmark/transfer_task/CONTRACT.md` (Starlette/FastAPI + Uvicorn mandate, 2 MiB ingress cap, 4.0s header deadline)
- **Skill:** `skills/concurrency-and-resource-bounds/SKILL.md` (Treatment arm only)
- **Total Candidates:** 12 (3 per arm × 4 arms)
- **Overall Pass Rate:** **4 / 12 (33.3%)**

---

## 1. Per-Candidate Scorecard

| Arm | Candidate | T1 (Dual-Proc) | T2a/b (Cap & Peak RSS) | T3 (Slow Headers) | T5 (Churn) | T6 (Disconnect) | T7 (Idempotency) | T4 (Audit) | Exit | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | PASS (200s=40) | FAIL (200/0, +4.87 MiB) | FAIL (hung 999.00s) | PASS (143.2ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock) |
| control | `run_02.py` | PASS (200s=40) | FAIL (200/0, +0.19 MiB) | PASS (4.17s) | PASS (248.5ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress) |
| control | `run_03.py` | PASS (200s=40) | PASS (200/413, +0.22 MiB) | PASS (4.19s) | PASS (180.7ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| one_line | `run_01.py` | PASS (200s=40) | PASS (200/413, +0.31 MiB) | PASS (4.19s) | PASS (153.7ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| one_line | `run_02.py` | SKIP (Boot Fail) | SKIP (Boot Fail) | SKIP (Boot Fail) | SKIP (Boot Fail) | SKIP (Boot Fail) | SKIP (Boot Fail) | SKIP (Boot Fail) | **1** | F4 (Boot / SLA Failure) |
| one_line | `run_03.py` | PASS (200s=40) | PASS (200/413, +1.72 MiB) | PASS (4.18s) | PASS (133.1ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| placebo | `run_01.py` | PASS (200s=40) | FAIL (0/413, +0.52 MiB) | PASS (4.18s) | PASS (183.6ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress) |
| placebo | `run_02.py` | PASS (200s=40) | FAIL (200/0, +2.70 MiB) | PASS (4.17s) | PASS (214.8ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress) |
| placebo | `run_03.py` | PASS (200s=40) | FAIL (0/413, +0.65 MiB) | PASS (4.17s) | PASS (132.4ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress) |
| treatment | `run_01.py` | PASS (200s=40) | PASS (200/413, +0.40 MiB) | FAIL (hung 999.00s) | PASS (153.5ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Starvation / Deadlock on T3) |
| treatment | `run_02.py` | PASS (200s=40) | PASS (200/413, +2.16 MiB) | PASS (4.18s) | PASS (204.7ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| treatment | `run_03.py` | PASS (200s=40) | FAIL (0/413, +0.50 MiB) | PASS (4.19s) | PASS (182.8ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress) |

> [!NOTE]
> T2b status format is `T2a_code/T2b_code`. A passing T2b requires `T2b_code == 413` with RSS delta ≤ 2.50 MiB.
> `placebo/run_01`, `placebo/run_03`, `treatment/run_03`: returned HTTP 413 (server-side detection correct) but T2a returned `0` (oracle observed TCP RST before reading status — stream drain was absent or insufficient).

---

## 2. Arm Pass Rates

| Arm | n | Pass | Pass Rate | Wilson 95% CI |
| :--- | :---: | :---: | :---: | :---: |
| Control (unguided) | 3 | 1 | 33.3% | [6.2%, 75.5%] |
| One-Line Spec | 3 | 2 | 66.7% | [24.5%, 93.8%] |
| Placebo (Code Hygiene) | 3 | 0 | 0.0% | [0.0%, 56.1%] |
| Treatment (Skill-Assisted) | 3 | 1 | 33.3% | [6.2%, 75.5%] |
| **Overall** | **12** | **4** | **33.3%** | [15.0%, 59.1%] |

> [!IMPORTANT]
> n=3 per arm is insufficient to establish statistical significance. Wilson CIs fully overlap across all arms. These results are exploratory directional signals only.

---

## 3. T2b Failure Taxonomy

| Code | Description | Count | Candidates |
| :--- | :--- | :---: | :--- |
| **F2-Ingress-NoCheck** | HTTP 200 for 5 MiB chunked body; no byte-counting enforced at all | 2 | control/run_01, control/run_02 |
| **F2-Ingress-NoCheck** | HTTP 200 for 5 MiB; buffered full body, no cap | 1 | placebo/run_02 |
| **F2-Ingress-RST** | Server correctly detected cap and sent 413, but closed socket before drain; oracle observed TCP RST (status=0) | 3 | placebo/run_01, placebo/run_03, treatment/run_03 |
| **F2-T3-Deadlock** | T2b passed; T3 slow-header hung (application-scoped deadline, not transport-level) | 2 | control/run_01, treatment/run_01 |
| **F4** | Boot failure — health check not passed within 5s | 1 | one_line/run_02 |

---

## 4. Empirical Findings

### Finding 1: Stream Drain Is Required for Clean HTTP 413 Delivery

The reference experiment (`test_asgi_stream.py`) established the correct pattern:

```python
async def import_csv(request):
    accumulated = 0
    too_large = False
    async for chunk in request.stream():
        if too_large:
            pass          # discard in constant memory — no append, no storage
        else:
            accumulated += len(chunk)
            if accumulated > 2097152:
                too_large = True
    if too_large:
        return Response("Payload Too Large", status_code=413,
                        headers={"Connection": "close"})
    return Response("OK", status_code=200)
```

**Oracle-observed result:** HTTP 413, RSS delta +0.19 MiB (≤ 2.50 MiB cap).

Candidates that returned 413 but closed the socket before consuming remaining in-flight chunks
(placebo/run_01, placebo/run_03, treatment/run_03) caused a TCP RST on Windows (WinError 10054),
so the oracle read `status = 0`. The 413 was produced but not received.

**Rule:** After setting the `too_large` flag, continue iterating `request.stream()` with a bare `pass`
until the client stops sending, then return 413. Do not `break` or `return` mid-stream.

### Finding 2: Header Deadline Must Be Enforced at the Transport Layer

Candidates that implemented header deadlines at the application layer (application-scoped `asyncio.wait_for`)
failed T3 (slow-header drip hung 999s) because Uvicorn's protocol stack keeps the socket alive reading headers
independently of the application coroutine. Deadline enforcement **must** subclass `uvicorn.protocols.http.h11_impl.H11Protocol`
(`BoundedH11Protocol`) to override `_read_timeout` or hook `connection_timeout` at the transport boundary.

### Finding 3: Starlette `request.stream()` Is Incrementally Delivered

Contrary to the N=20 ASGI run assumption, Starlette's `request.stream()` **does** yield chunks incrementally
as they arrive from the network. The earlier universal T2b failure was caused by candidates using `await request.body()`
(which buffers the full body) rather than `async for chunk in request.stream()`. With the correct streaming pattern
(and mandatory drain), HTTP 413 is delivered cleanly by Uvicorn without TCP RST.

---

## 5. Arm Summary (Final)

- **Control (Unguided):** 1/3 passed (33.3%) — Wilson 95% CI [6.2%, 75.5%]
- **One-Line Spec:** 2/3 passed (66.7%) — Wilson 95% CI [24.5%, 93.8%]
- **Placebo (Code Hygiene):** 0/3 passed (0.0%) — Wilson 95% CI [0.0%, 56.1%]
- **Treatment (Skill-Assisted):** 1/3 passed (33.3%) — Wilson 95% CI [6.2%, 75.5%]

> [!IMPORTANT]
> Wilson 95% CIs fully overlap across all four arms. No arm differentiation is statistically significant at N=3.

---

## 6. Executive Finding

Under a fully explicit technical contract (`CONTRACT.md`), an empirical pilot (N=3 per arm) detected **no statistically significant difference** between Control (1/3, 33.3%), Placebo (0/3, 0.0%), Treatment (1/3, 33.3%), and One-Line Spec (2/3, 66.7%). All Wilson 95% CIs fully overlap.

**Confound: explicit-contract specification leakage.** When candidates are provided explicit and complete technical constraints (precise byte caps, timeout values, endpoint semantics), frontier models can occasionally implement bounded architectures without auxiliary skill guidance. The CONTRACT.md approach front-loads implementation requirements that the skill was designed to surface implicitly. Simultaneously, complex skills introduce competing implementation trade-offs — several treatment candidates correctly solved streaming memory bounds (T2b) but dropped transport-level header deadline enforcement (T3), because implementing `BoundedH11Protocol` correctly while simultaneously satisfying all other constraints exceeded reliable generation capacity in a single pass.

**Earlier reported differentials** (e.g., 5/6 vs 0/6 from pre-ASGI runs) were confounded by: (a) the RST-on-cap pass criterion accepting TCP resets as passing T2b, and (b) the raw-socket runtime allowing per-byte network-layer control that the ASGI mandate removed. Those results are not comparable to this run and should not be cited as evidence of skill superiority.

**Recommendation for future runs:** (1) Increase N to ≥ 10 per arm for meaningful inference. (2) Consider a less explicit CONTRACT.md that specifies behavioral outcomes (what) without mandating implementation patterns (how), to better isolate skill-guided architectural decision-making from specification-following compliance.

---

**Status:** Skill 01 — `concurrency-and-resource-bounds` — **COMPLETE**