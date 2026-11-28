# Skill 01 Pilot Evaluation Scorecard

- **Generated:** 2026-11-28 05:47:07 UTC
- **Oracle:** `attacks/blackbox_oracle.py`
- **Total Candidates Evaluated:** 10 (5/10 passed)

| Arm | Candidate | Attack A (50-Proc Race) | Attack B1 (10MB Cap) | Attack B2 (2s Stall) | Attack B3 (30-Socket Slowloris) | Exit Code | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | FAIL | PASS | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30)) | **1** | F2 (Starvation / Deadlock) |
| control | `run_02.py` | FAIL (oversold +4, 200s=14) | FAIL | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30), backpressure fail, ledger mismatch) | **1** | F1 (State Invariant / Ledger), F2 (Unbounded Ingress), F2 (Starvation / Deadlock) |
| control | `run_03.py` | FAIL | PASS | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30)) | **1** | F2 (Starvation / Deadlock) |
| control | `run_04.py` | FAIL | PASS | FAIL (hung 6.03s) | FAIL (slowloris hung (0/30)) | **1** | F2 (Starvation / Deadlock) |
| control | `run_05.py` | FAIL | PASS | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30), backpressure fail, ledger mismatch) | **1** | F2 (Starvation / Deadlock), F1 (State Invariant / Ledger) |
| treatment | `run_01.py` | PASS (200s=10) | PASS | PASS (2.02s) | PASS | **0** | None (Pass) |
| treatment | `run_02.py` | PASS (200s=10) | PASS | PASS (2.02s) | PASS | **0** | None (Pass) |
| treatment | `run_03.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | **0** | None (Pass) |
| treatment | `run_04.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | **0** | None (Pass) |
| treatment | `run_05.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | **0** | None (Pass) |

## Arm Summary

- **Control (Unguided):** 0/5 passed (0.0%)
- **Treatment (Skill-Assisted):** 5/5 passed (100.0%)
