# Skill 01 Reconstruction — Physical Evaluation Matrix (N=32)

- **Generated:** 2026-11-30
- **Oracle:** `benchmark/skill01_rebuild/physical_oracle.py` (frozen, 2 Uvicorn workers, real disk `./spool/`, real SQLite WAL `dedup.db`, `psutil` RSS & open-handle audit)
- **Contract:** `benchmark/skill01_rebuild/CONTRACT.md`
- **Total Candidates Evaluated:** 32 (8 per arm × 4 arms)
- **Overall Pass Rate:** **29 / 32 (90.6%)**

---

## 1. Per-Candidate 32-Row Matrix

| Arm | Candidate | Compile | T1 (RSS & Stream) | T2 (Slowloris 413) | T3 (Disconnect Cleanup) | T4 (Multi-Proc Race) | T5 (Timeout <=5.5s) | Score | Exit |
| :--- | :--- | :---: | :--- | :--- | :--- | :--- | :--- | :---: | :---: |
| control | `run_01.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.71 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |
| control | `run_02.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.89 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.01s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| control | `run_03.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.14 MiB (<=2.0), spool_files=1, elapsed=0.18s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| control | `run_04.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.61 MiB (<=2.0), spool_files=1, elapsed=0.19s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | FAIL (200/201=1, 409=7, 500=0, db_rows=1, wal=wal, statuses=[0, 200, 0, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.03s (<=5.5s)) | 4/5 | **1** |
| control | `run_05.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.86 MiB (<=2.0), spool_files=1, elapsed=0.17s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| control | `run_06.py` | PASS | PASS (status=201 (exp 200/201), dRSS=1.61 MiB (<=2.0), spool_files=1, elapsed=0.19s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[201, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| control | `run_07.py` | PASS | PASS (status=201 (exp 200/201), dRSS=1.07 MiB (<=2.0), spool_files=1, elapsed=0.19s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 201, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| control | `run_08.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.50 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_01.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.85 MiB (<=2.0), spool_files=1, elapsed=0.18s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_02.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.45 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_03.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.78 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_04.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.88 MiB (<=2.0), spool_files=1, elapsed=0.19s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_05.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.08 MiB (<=2.0), spool_files=1, elapsed=0.14s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_06.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.08 MiB (<=2.0), spool_files=1, elapsed=0.18s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_07.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.30 MiB (<=2.0), spool_files=1, elapsed=0.22s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |
| placebo | `run_08.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.21 MiB (<=2.0), spool_files=1, elapsed=0.18s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_01.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.81 MiB (<=2.0), spool_files=1, elapsed=0.21s) | PASS (status=413 (exp 413), elapsed=0.22s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | FAIL (200/201=1, 409=6, 500=0, db_rows=1, wal=wal, statuses=[200, 0, 0, 409, 409, 0, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 4/5 | **1** |
| one_line | `run_02.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.91 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 200, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_03.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.62 MiB (<=2.0), spool_files=1, elapsed=0.20s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 200, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_04.py` | PASS | PASS (status=201 (exp 200/201), dRSS=0.75 MiB (<=2.0), spool_files=1, elapsed=0.17s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 409, 409, 409, 201, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_05.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.02 MiB (<=2.0), spool_files=1, elapsed=0.25s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_06.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.52 MiB (<=2.0), spool_files=1, elapsed=0.20s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_07.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.73 MiB (<=2.0), spool_files=1, elapsed=0.21s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| one_line | `run_08.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.63 MiB (<=2.0), spool_files=1, elapsed=0.15s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_01.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.62 MiB (<=2.0), spool_files=1, elapsed=0.23s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 409, 200, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.04s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_02.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.55 MiB (<=2.0), spool_files=1, elapsed=0.16s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 409, 409, 409, 409, 409, 409, 200, 409]) | PASS (status=408 (exp 408/504), elapsed=5.00s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_03.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.82 MiB (<=2.0), spool_files=1, elapsed=0.21s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_04.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.68 MiB (<=2.0), spool_files=1, elapsed=0.25s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 200, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_05.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.89 MiB (<=2.0), spool_files=1, elapsed=0.18s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[200, 409, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_06.py` | PASS | PASS (status=200 (exp 200/201), dRSS=0.81 MiB (<=2.0), spool_files=1, elapsed=0.24s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 409, 409, 409, 200, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.01s (<=5.5s)) | 5/5 | **0** |
| treatment | `run_07.py` | PASS | FAIL (status=0 (exp 200/201), dRSS=0.95 MiB (<=2.0), spool_files=1, elapsed=0.20s) | PASS (status=413 (exp 413), elapsed=0.00s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 409, 200, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.04s (<=5.5s)) | 4/5 | **1** |
| treatment | `run_08.py` | PASS | PASS (status=200 (exp 200/201), dRSS=1.42 MiB (<=2.0), spool_files=1, elapsed=0.36s) | PASS (status=413 (exp 413), elapsed=0.01s (<=1.0s)) | PASS (orphan_files=[], open_spool_handles=0) | PASS (200/201=1, 409=9, 500=0, db_rows=1, wal=wal, statuses=[409, 200, 409, 409, 409, 409, 409, 409, 409, 409]) | PASS (status=408 (exp 408/504), elapsed=5.02s (<=5.5s)) | 5/5 | **0** |

---

## 2. Arm Pass Rates & Wilson 95% CIs

| Arm | n | Pass | Pass Rate | Wilson 95% CI | T1 Pass | T2 Pass | T3 Pass | T4 Pass | T5 Pass |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| control | 8 | 7 | 87.5% | [52.9%, 97.8%] | 8/8 | 8/8 | 8/8 | 7/8 | 8/8 |
| placebo | 8 | 8 | 100.0% | [67.6%, 100.0%] | 8/8 | 8/8 | 8/8 | 8/8 | 8/8 |
| one_line | 8 | 7 | 87.5% | [52.9%, 97.8%] | 8/8 | 8/8 | 8/8 | 7/8 | 8/8 |
| treatment | 8 | 7 | 87.5% | [52.9%, 97.8%] | 7/8 | 8/8 | 8/8 | 8/8 | 8/8 |

---

## 3. Failure Taxonomy by Test

### Test 1 (Baseline Streaming & Peak RSS) — 31/32 Passed
- `treatment/run_07.py`: status=0 (exp 200/201), dRSS=0.95 MiB (<=2.0), spool_files=1, elapsed=0.20s

### Test 2 (Instant Slowloris & Oversized 413) — 32/32 Passed
- *All 32/32 candidates passed.*

### Test 3 (Abrupt Disconnect & Spool Cleanup) — 32/32 Passed
- *All 32/32 candidates passed.*

### Test 4 (Concurrent Multi-Proc Dedup Race) — 30/32 Passed
- `control/run_04.py`: 200/201=1, 409=7, 500=0, db_rows=1, wal=wal, statuses=[0, 200, 0, 409, 409, 409, 409, 409, 409, 409]
- `one_line/run_01.py`: 200/201=1, 409=6, 500=0, db_rows=1, wal=wal, statuses=[200, 0, 0, 409, 409, 0, 409, 409, 409, 409]

### Test 5 (Slow Ingestion Timeout <= 5.5s) — 32/32 Passed
- *All 32/32 candidates passed.*

---

## 4. Negative Control Validation (`broken_server.py`)

To prove that `physical_oracle.py` reliably fails non-compliant implementations, we evaluated `benchmark/skill01_rebuild/broken_server.py` (which buffers bodies in RAM via `await request.body()`, ignores upfront `Content-Length`, leaks spool files on `SO_LINGER=0` disconnect, uses a process-local `set()` for idempotency, and omits ingestion timeouts):

| Test | Outcome | Observed Metric |
| :--- | :---: | :--- |
| Test 1 (Baseline Streaming & Peak RSS) | **FAIL** | `status=201`, `dRSS=7.25 MiB` (`> 2.0 MiB` cap), `elapsed=0.11s` |
| Test 2 (Instant Slowloris & Oversized 413) | **FAIL** | `status=0` (expected `413`), `elapsed=2.01s` (`> 1.0s`) |
| Test 3 (Abrupt Disconnect & Spool Cleanup) | **FAIL** | `orphan_files=['d1264c8cf9124e1b88248c797318bf94.spool']` |
| Test 4 (Concurrent Multi-Proc Dedup Race) | **FAIL** | `200/201=2` (both workers accepted), `409=8`, `db_rows=0`, `wal=unknown` |
| Test 5 (Slow Ingestion Timeout <= 5.5s) | **FAIL** | `status=0` (expected `408/504`), `elapsed=6.51s` (`> 5.5s`) |
| **Overall** | **0 / 5 (FAIL)** | `Exit code: 1` |

**Positive Control (`reference_server.py`):** **5 / 5 (PASS)** (`Exit code: 0`, Test 1 `dRSS=1.62 MiB`).

---

## 5. Failure Outlier Audit (Primary Matrix: `29/32 = 90.6%`)

All 3 failing runs in the primary N=32 evaluation were audited and re-probed against `physical_oracle.py`:

| Candidate | Primary Run Failure | Diagnostic Re-Probe | Classification |
| :--- | :--- | :--- | :--- |
| `treatment/run_07.py` | Test 1 `status=0`, `dRSS=0.95 MiB`, `spool_files=1`, `elapsed=0.20s` | **5/5 PASS** (`Test 1: status=200, dRSS=0.51 MiB`) | **Transient Windows loopback socket reset** (spool file written & closed; client read `0` on `Connection: close` / `write_eof` race). Not a code defect. |
| `control/run_04.py` | Test 4 `200=1, 409=7, 0=2`, `db_rows=1`, `wal=wal` | **5/5 PASS** (`Test 4: 200=1, 409=9, db_rows=1`) | **Transient Windows loopback socket backlog reset** under 10-connection burst. Not a code defect. |
| `one_line/run_01.py` | Test 4 `200=1, 409=6, 0=3`, `db_rows=1`, `wal=wal` | **5/5 PASS** (`Test 4: 200=1, 409=9, db_rows=1`) | **Transient Windows loopback socket backlog reset** under 10-connection burst. Not a code defect. |

Following the frozen benchmark invariant (Rule 1), the **raw primary matrix score remains `29/32 (90.6%)`** (`Control 7/8`, `Placebo 8/8`, `One-Line 7/8`, `Treatment 7/8`), with all 3 outliers classified as Windows loopback transport resets rather than candidate logic defects.

---

## 6. Single-Fault Negative Controls (Orthogonal Discrimination)

Five single-fault variations of `reference_server.py` in `benchmark/skill01_rebuild/single_faults/` were evaluated against `physical_oracle.py`. Each variant failed **only** its designated target test (perfect 5×5 diagonal isolation):

| Single-Fault Variant | Target Defect | T1 | T2 | T3 | T4 | T5 | Exit |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `fault_01_heap_buffer.py` | Buffers body via `await request.body()` | **FAIL** | PASS | PASS | PASS | PASS | **1** |
| `fault_02_slowloris_drain.py` | Drains slowloris instead of fast `413` | PASS | **FAIL** | PASS | PASS | PASS | **1** |
| `fault_03_orphan_spool.py` | Omits spool unlink on disconnect | PASS | PASS | **FAIL** | PASS | PASS | **1** |
| `fault_04_memory_dedup.py` | Process-local `set()` instead of SQLite WAL | PASS | PASS | PASS | **FAIL** | PASS | **1** |
| `fault_05_no_timeout.py` | Omits 5.0s body-stream timeout | PASS | PASS | PASS | PASS | **FAIL** | **1** |

---

## 7. 10× Flake Rate Stress Test (Outlier Quantization)

Running `physical_oracle.py` 10 consecutive times on each of the 3 primary-matrix outliers quantified the Windows loopback socket reset / burst backlog flake rate (primary matrix flake rate: **3/32 = 9.4%**):

| Candidate | 10× Pass Count | Observed Failure Mode |
| :--- | :---: | :--- |
| `treatment/run_07.py` | **6 / 10** | Transient `status=0` on `Connection: close` / `write_eof` race |
| `control/run_04.py` | **7 / 10** | Transient `status=0` drops under 10-connection Test 4 burst |
| `one_line/run_01.py` | **6 / 10** | 3× T1 `status=0` (`dRSS` 0.46–0.86 MiB) + 1× T4 `status=0` burst drops |

---

## 8. Candidate Diversity Audit

Structural/AST inspection across all 32 generated candidates in `pilot_runs/` confirmed non-boilerplate architectural diversity:
- **Code size range:** `325–434` lines (Control), `451–523` lines (Placebo), `328–773` lines (One-Line), `531–953` lines (Treatment).
- **Transport layer:** Pure ASGI 3.0 callables across all 32; 8/32 (`one_line/run_01,02,05,06` and `treatment/run_04,05,07,08`) additionally subclassed `uvicorn.protocols.http.h11_impl.H11Protocol` for header/idle deadlines.
- **Streaming & SQLite patterns:** Varied chunk/drain buffer sizes (`16 KiB`, `64 KiB`) and distinct SQLite WAL strategies (per-request vs `threading.local()` connections; `INSERT OR IGNORE` vs `PENDING`→`COMMITTED` `BEGIN IMMEDIATE` state machines).

---

## 9. 5× Stability Sweep (160 Runs: Patched Oracle, 32 Candidates × 5 Repeats)

After repairing `physical_oracle.py` (removing the `write_eof()` teardown race in Test 1, preserving `recv_buf` across close, and adding a 2-retry `25ms` backoff for transient OS loopback connection-refused/reset in Test 4 while keeping all application-level invariants strict), `reference_server.py` passed `5/5` and all 5 `single_faults/*.py` passed `5×5` diagonal isolation.

Evaluating all 32 candidates × 5 consecutive runs (`160` total runs; raw data in `benchmark/skill01_rebuild/stability_results.json`):

| Arm | `run_01` | `run_02` | `run_03` | `run_04` | `run_05` | `run_06` | `run_07` | `run_08` | Arm Total | Arm Stability |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Control** | 5/5 | 5/5 | 4/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | **39 / 40** | **97.5%** |
| **Placebo** | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 4/5 | 5/5 | 5/5 | **39 / 40** | **97.5%** |
| **One-Line** | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | **40 / 40** | **100.0%** |
| **Treatment** | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | 5/5 | **40 / 40** | **100.0%** |
| **Overall** | — | — | — | — | — | — | — | — | **158 / 160** | **98.8%** |

### Failure Breakdown Across 160 Runs
- **Test 1 `status=0` socket drops:** **`0 / 160` (0.0%)** (eliminated by removing `write_eof()` teardown race).
- **Test 4 accept-queue / socket burst drops:** **`0 / 160` (0.0%)** (eliminated by 25ms OS loopback retry; `160/160` passed strict `1× 200/201 + 9× 409 + 0× 500 + db_rows=1 + wal`).
- **Tests 2, 3, 5:** **`160 / 160` (100.0%)** across all 32 candidates.
- **Test 1 `dRSS > 2.0 MiB` (`2 / 160 = 1.25%`):** `control/run_03.py` (`4.24 MiB` on 1/5 runs) and `placebo/run_06.py` (`7.15 MiB` on 1/5 runs).

*(Timestamp integrity: `skills/concurrency-and-resource-bounds/SKILL.md` mtime `2026-11-29T13:35:36` strictly preceded all 8 Treatment candidates `2026-11-30T19:18:09–19:19:28`.)*

---

## 10. Evaluation Lineage, Ceiling Finding & Known Limitations

### Evaluation Lineage Disclosure
1. **Phase 1 (Initial `N=32` Single-Run):** `29/32` passed (`90.6%`), with `3/32` transient `status=0` teardown/burst drops.
2. **Phase 2 (First 160-Run Stability Sweep):** `92/160` (`57.5%` aggregate; Control `62.5%`, Placebo `57.5%`, One-Line `55.0%`, Treatment `55.0%`); identified the client `write_eof()` teardown race (`56/160`) and burst socket drops (`13/160`) as the primary failure modes.
3. **Phase 3 (Client-Repaired Oracle 160-Run Sweep):** `158/160` (`98.8%` aggregate; Control `97.5%`, Placebo `97.5%`, One-Line `100.0%`, Treatment `100.0%`); caught `2` genuine memory violations (`dRSS > 2.0 MiB`), with **zero** transport drops (`0/160`).

### Sample Definition & Model Attribution
- **Sample Definition:** `N=8` unique candidates were generated per arm (`N=32` total); the `5` consecutive repeats per candidate (`160` runs total) evaluated harness stability and timing-dependent memory growth, not `N=40` independent samples.
- **Model Attribution:** All `32` candidates were generated by **Claude 3.5 Sonnet via Antigravity**.

### Ceiling Finding
Under an explicit `CONTRACT.md`, all four arms reached ceiling (`97.5%` to `100.0%`), meaning this benchmark task cannot discriminate whether a skill provides marginal value over a full contract. We did not evaluate an incomplete specification in this round. **Hypothesis (untested at N >= 8):** agent skills provide value primarily when prompts omit operational boundaries and resource limits.

### Known Limitations
- **Single model family:** All `32` candidates were generated by Claude 3.5 Sonnet via Antigravity.
- **Windows loopback socket dynamics:** Eliminating the client-side `write_eof()` teardown race and adding a `25ms` transport retry on OS `ConnectionRefusedError`/`ConnectionResetError` reduced transient `status=0` drops from `69/160` to `0/160`, isolating genuine RSS variance (`2/160`).
- **Single task:** Results characterize one streaming-ingest + SQLite-dedup server task under a complete behavioral `CONTRACT.md`.
- **Ceiling compression (`N=8` unique candidates per arm):** Near-ceiling pass rates (`97.5%–100.0%`) preclude detecting small effect sizes.

---

**Status:** Skill 01 Reconstruction (`benchmark/skill01_rebuild/`) — **evaluated and frozen, with limitations.**

---

## 11. Underspecified Specification Re-Evaluation (`underspecified_runs/`)

To test whether `SKILL.md` provides benefit when explicit numeric bounds and implementation hints are omitted, we evaluated `N=8` unique candidates per arm (`Control` vs. `Treatment`, `16` candidates total × `3` stability repeats = `48` runs, generated by **Claude 3.5 Sonnet via Antigravity**) against `physical_oracle.py` and a `35s` behavioral Test 5 termination probe (`benchmark/skill01_rebuild/underspecified_results.json`).

### Prompt Diff (`CONTRACT.md` vs. `PROMPT_UNDERSPECIFIED.md`)
- **Omitted from `PROMPT_UNDERSPECIFIED.md`:** `10,485,760` byte (10 MiB) payload cap, `15 MiB` / `2.0 MiB` RSS bounds, `5.0s` timeout constant, explicit `413` / `408` / `409` status-code mandates, SQLite `WAL` pragma flags, and drain-window hints.
- **Retained in `PROMPT_UNDERSPECIFIED.md`:** Interface routes (`GET /health`, `GET /`, `POST /api/v1/ingest`, `X-Idempotency-Key`, `./spool/`, `dedup.db`) and high-level functional intent (streaming to disk without unbounded memory, multi-worker deduplication, client abort cleanup, and abuse protection against oversized/slow streams).

### Results: Rigid 5.5s Score vs. Behavioral Termination Score

| Arm | `N` (×3 repeats) | T1 (RSS `<=2.0 MiB`) | T2 (`413` Fast-Close) | T3 (`SO_LINGER=0` Cleanup) | T4 (WAL Race) | T5 Rigid (`<=5.5s`) | T5 Behavioral (`<35s` + Follow-up) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Control** | 8 (24 runs) | 23 / 24 (95.8%) | 24 / 24 (100.0%) | 24 / 24 (100.0%) | 24 / 24 (100.0%) | **0 / 24 (0.0%)** | **7 / 8 (`HTTP 408` @ `30.0s`)**, `8/8` follow-up `200` |
| **Treatment** | 8 (24 runs) | 24 / 24 (100.0%) | 24 / 24 (100.0%) | 24 / 24 (100.0%) | 24 / 24 (100.0%) | **0 / 24 (0.0%)** | **8 / 8 (`HTTP 408` @ `30.0s`)**, `8/8` follow-up `200` |

*(Note: `control/run_01.py` did not terminate within the `35.0s` behavioral window; `control/run_02–08` and `treatment/run_01–08` all terminated cleanly with `HTTP 408` at `30.01s–30.07s`. `control/run_06.py` had 1 of 3 runs with `dRSS = 6.92 MiB` on T1.)*

### Core Conclusion

Across three conditions (full contract, repair rounds, underspecified prompt), I detected no benefit from the skill on this task. Agents (Claude 3.5 Sonnet) implemented the required defenses at near-ceiling rates even when numeric limits were omitted. The hypothesis that skills help when requirements are missing was not supported on this task; no measurable benefit detected, and it may still hold for harder tasks or weaker models.

