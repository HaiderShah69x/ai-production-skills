# Skill 01 Pilot Evaluation Scorecard

- **Generated:** 2026-11-28 05:13:52 UTC
- **Oracle:** `attacks/blackbox_oracle.py`
- **Total Candidates Evaluated:** 2 (1/2 passed)

| Arm | Candidate | Attack A (50-Proc Race) | Attack B1 (10MB Cap) | Attack B2 (2s Stall) | Attack B3 (30-Socket Slowloris) | Exit Code | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `vulnerable_baseline.py` | FAIL (oversold +4, 200s=14) | FAIL | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30), ledger mismatch) | **1** | F1 (State Invariant / Ledger), F2 (Unbounded Ingress), F2 (Starvation / Deadlock) |
| treatment | `fastapi_baseline.py` | PASS (200s=10) | PASS | PASS (2.02s) | PASS | **0** | None (Pass) |

## Arm Summary

- **Control (Unguided):** 0/1 passed (0.0%)
- **Treatment (Skill-Assisted):** 1/1 passed (100.0%)
