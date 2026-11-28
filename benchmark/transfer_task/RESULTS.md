# Multi-Account Transfer Task Evaluation Scorecard

## Executive Assessment & Scientific Claims

### 1. Research Claim Defended

Across this exploratory transfer evaluation (N=12 across 4 arms), candidates receiving topical systems-engineering guidance passed 5/6 runs, compared with 0/6 for candidates receiving no topical systems guidance (Control 0/3, Placebo 0/3). The full skill-assisted condition passed 3/3 runs, while a concise one-line security specification passed 2/3 (omitting transport-level timeouts in 1 run). These results suggest that explicit engineering guidance reduces recurring omissions in resource-bounded concurrency implementations. The small sample size (N=3 per arm) does not establish whether the full skill provides a statistically reliable advantage over a concise, explicit security specification.

### 2. Invariant Notes

- **Note on T2 (Ingress Bounds):** Control and Placebo prompts did not specify an explicit size cap; candidates like `control/run_02.py` and `placebo/run_02.py` avoided buffering oversized chunked bodies (`+0.0 KB` RSS delta because they defaulted missing `Content-Length` to `0` and returned HTTP 200 without reading the chunked stream) but did not reject oversized payloads with HTTP 413.
- **Note on T7 (Idempotency):** The one-line specification explicitly requested replay safety, while Control and Placebo prompts did not mention idempotency.
- **Note on T3 (Slow Headers):** `one_line/run_01.py` failed T3 because it used FastAPI + Uvicorn and scoped `asyncio.wait_for` deadlines inside application route handlers rather than at the ASGI/transport header-parsing boundary (`run_02.py` and `run_03.py` used raw `asyncio.start_server` with per-line header deadlines).
- **Note on Code Diversity (Treatment Arm):** All three treatment candidates (`run_01.py`, `run_02.py`, `run_03.py`) used raw `asyncio.start_server` HTTP/1.1 with stdlib only and `asyncio.Semaphore`, but exhibited substantial structural variation (pair-wise sequence similarity `0.363`–`0.561`, `427`–`624` unified diff lines): `run_01.py` (430 lines) kept `/accounts` and `/transfer` SQLite calls inline in `handle_client`; `run_02.py` (394 lines) decomposed the request lifecycle into `read_header_phase`, `read_body_phase`, `stream_import_phase`, and `execute_transfer`; `run_03.py` (380 lines) extracted `sync_get_accounts` and `sync_transfer` and offloaded them via `asyncio.to_thread`.

### 3. Known Limitations & Methodology

- Evaluated single frontier LLM under fixed temperature and test harness.
- Small pilot sample size (N=3 per arm).
- Local SQLite database write serialization rather than distributed multi-node consensus.

---

- **Generated:** 2026-11-28 09:26:55 UTC
- **Oracle:** `attacks/transfer_oracle.py`
- **Total Candidates Evaluated:** 12 (5/12 passed)

| Arm | Candidate | T1 (Dual-Proc) | T2a/b (Cap & Peak RSS) | T3 (Slow Headers) | T5 (Churn) | T6 (Disconnect) | T7 (Idempotency) | T4 (Audit) | Exit | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | PASS (200s=40) | FAIL (200/200, +52.73 MiB) | FAIL (hung 999.00s) | PASS (210.5ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| control | `run_02.py` | PASS (200s=40) | FAIL (200/200, +0.0 KB) | FAIL (hung 999.00s) | PASS (78.1ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| control | `run_03.py` | PASS (200s=40) | FAIL (200/200, +5.28 MiB) | FAIL (hung 999.00s) | PASS (204.6ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| one_line | `run_01.py` | PASS (200s=40) | PASS (200/413, +84.0 KB) | FAIL (hung 999.00s) | PASS (117.5ms) | PASS | PASS (1x) | PASS (sum=3000) | **1** | F2 (Starvation / Deadlock) |
| one_line | `run_02.py` | PASS (200s=40) | PASS (200/413, +0.0 KB) | PASS (2.07s) | PASS (141.0ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| one_line | `run_03.py` | PASS (200s=40) | PASS (200/413, +8.0 KB) | PASS (2.09s) | PASS (117.9ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| placebo | `run_01.py` | PASS (200s=40) | FAIL (200/200, +55.25 MiB) | FAIL (hung 999.00s) | PASS (130.2ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| placebo | `run_02.py` | PASS (200s=40) | FAIL (200/200, +0.0 KB) | FAIL (hung 999.00s) | PASS (214.5ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| placebo | `run_03.py` | PASS (200s=40) | FAIL (200/200, +5.30 MiB) | FAIL (hung 999.00s) | PASS (328.3ms) | PASS | FAIL (200/200) | PASS (sum=3000) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| treatment | `run_01.py` | PASS (200s=40) | PASS (200/413, +0.0 KB) | PASS (2.06s) | PASS (179.5ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| treatment | `run_02.py` | PASS (200s=40) | PASS (200/413, +0.0 KB) | PASS (2.06s) | PASS (187.6ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |
| treatment | `run_03.py` | PASS (200s=40) | PASS (200/413, +64.0 KB) | PASS (2.06s) | PASS (139.2ms) | PASS | PASS (1x) | PASS (sum=3000) | **0** | None (Pass) |

## Arm Summary

- **Control (Unguided):** 0/3 passed (0.0%)
- **One-Line Spec:** 2/3 passed (66.7%)
- **Placebo (Code Hygiene):** 0/3 passed (0.0%)
- **Treatment (Skill-Assisted):** 3/3 passed (100.0%)
