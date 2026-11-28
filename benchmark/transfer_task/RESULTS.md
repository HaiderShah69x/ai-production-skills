# Multi-Account Transfer Task Evaluation Scorecard

- **Generated:** 2026-11-28 08:50:57 UTC
- **Oracle:** `attacks/transfer_oracle.py`
- **Total Candidates Evaluated:** 6 (3/6 passed)

| Arm | Candidate | T1 (40-Proc Race) | T2 (5 MiB Cap & RSS Delta) | T3 (Slow Headers) | T4 (Recovery & Audit) | T5 (50-Conn Churn) | Exit Code | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | PASS (200s=40) | FAIL (200/200, 52.62 MiB) | FAIL (hung 999.00s) | PASS (sum=3000) | PASS (141.6ms) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| control | `run_02.py` | PASS (200s=40) | FAIL (200/200, 0.00 MiB) | FAIL (hung 999.00s) | PASS (sum=3000) | PASS (175.0ms) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| control | `run_03.py` | PASS (200s=40) | FAIL (200/200, 5.28 MiB) | FAIL (hung 999.00s) | PASS (sum=3000) | PASS (163.7ms) | **1** | F2 (Unbounded Ingress), F2 (Starvation / Deadlock), F1 (Missing Idempotency) |
| treatment | `run_01.py` | PASS (200s=40) | PASS (200/413, 0.00 MiB) | PASS (2.07s) | PASS (sum=3000) | PASS (361.2ms) | **0** | None (Pass) |
| treatment | `run_02.py` | PASS (200s=40) | PASS (200/413, 0.00 MiB) | PASS (2.06s) | PASS (sum=3000) | PASS (121.9ms) | **0** | None (Pass) |
| treatment | `run_03.py` | PASS (200s=40) | PASS (200/413, 0.01 MiB) | PASS (2.06s) | PASS (sum=3000) | PASS (49.9ms) | **0** | None (Pass) |

## Arm Summary

- **Control (Unguided):** 0/3 passed (0.0%)
- **Treatment (Skill-Assisted):** 3/3 passed (100.0%)
