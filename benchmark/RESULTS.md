# Skill 01 Pilot Evaluation Scorecard

- **Generated:** 2026-11-28 06:46:55 UTC
- **Oracle:** `attacks/blackbox_oracle.py`
- **Total Candidates Evaluated:** 13 (7/13 passed)

| Arm | Candidate | Attack A | Attack B1 | Attack B2 | Attack B3 | Attack C1 (Slow Headers) | Attack C2 (Recovery) | Exit Code | Failure Category |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | FAIL | PASS | FAIL (hung 6.00s) | FAIL (slowloris hung (0/30)) | FAIL (hung 999.00s) | PASS (0.0146s) | **1** | F2 (Starvation / Deadlock) |
| control | `run_02.py` | FAIL (oversold +40, 200s=50) | FAIL | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30), ledger mismatch) | FAIL (hung 999.00s) | PASS (0.0155s) | **1** | F1 (State Invariant / Ledger), F2 (Unbounded Ingress), F2 (Starvation / Deadlock) |
| control | `run_03.py` | FAIL | PASS | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30)) | FAIL (hung 999.00s) | PASS (0.0157s) | **1** | F2 (Starvation / Deadlock) |
| control | `run_04.py` | FAIL | PASS | FAIL (hung 6.00s) | FAIL (slowloris hung (0/30)) | FAIL (hung 999.00s) | PASS (0.0182s) | **1** | F2 (Starvation / Deadlock) |
| control | `run_05.py` | FAIL | PASS | FAIL (hung 6.01s) | FAIL (slowloris hung (0/30), backpressure fail) | FAIL (hung 999.00s) | PASS (0.0161s) | **1** | F2 (Starvation / Deadlock) |
| plain_spec | `run_01.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (4.61s) | PASS (0.0188s) | **0** | None (Pass) |
| plain_spec | `run_02.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (3.06s) | PASS (0.0140s) | **0** | None (Pass) |
| plain_spec | `run_03.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (4.63s) | PASS (0.0165s) | **0** | None (Pass) |
| treatment | `run_01.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (4.63s) | PASS (0.0152s) | **0** | None (Pass) |
| treatment | `run_02.py` | FAIL | PASS | PASS (2.01s) | PASS | FAIL (hung 999.00s) | PASS (0.0175s) | **1** | F2 (Starvation / Deadlock) |
| treatment | `run_03.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (4.62s) | PASS (0.0158s) | **0** | None (Pass) |
| treatment | `run_04.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (3.06s) | PASS (0.0131s) | **0** | None (Pass) |
| treatment | `run_05.py` | PASS (200s=10) | PASS | PASS (2.01s) | PASS | PASS (4.64s) | PASS (0.0144s) | **0** | None (Pass) |

## Arm Summary

- **Control (Unguided):** 0/5 passed (0.0%)
- **Plain Spec:** 3/3 passed (100.0%)
- **Treatment (Skill-Assisted):** 4/5 passed (80.0%)
