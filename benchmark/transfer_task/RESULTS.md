# Multi-Account Transfer Task Evaluation Scorecard

## Executive Assessment & Scientific Claims

### 1. Research Claim Defended

On an out-of-distribution asynchronous ledger and streaming CSV task (N=12 across 4 arms):
- Unguided baseline (0/3) and length-matched hygiene placebo (0/3) failed ingress caps and slow-header checks (0/6 combined).
- High-level specification prompt passed 2/3 (omitted transport-level timeouts in 1 run).
- Structured engineering skill passed 3/3 across dual-process persistence, constant-memory chunked streaming, transport deadlines, disconnect atomicity, and idempotency replays.
- The data demonstrates that topical systems engineering guidance significantly reduces omission of production boundaries (5/6 vs 0/6), while statistically distinguishing the skill from a concise specification prompt requires higher replication (N >= 20).

### 2. Known Limitations & Methodology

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
