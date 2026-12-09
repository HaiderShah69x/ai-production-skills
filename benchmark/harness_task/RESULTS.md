# Adversarial Verification Harness — Skill 02 Final Evaluation Results

- **Generated:** 2026-11-30 (Hardened 108-mutant engine, Stage 1 → Stage 3 → Stage 2 gate)
- **Evaluator:** `attacks/run_skill02_benchmark.py`
- **SUT:** `fixtures/banking_fixtures.py` (108 semantic AST mutants via `fixtures/ast_mutator.py`; equivalent `return None -> return None` pruned; `InvalidIdempotencyKeyError` & `IdempotencyMismatchError` unmasked)
- **Contract:** `benchmark/harness_task/CONTRACT.md`
- **Skill:** `skills/adversarial-verification-harness/SKILL.md` (Treatment arm only)
- **Total Candidates Evaluated:** 12 (3 per arm × 4 arms)
- **Overall Pass Rate:** **12 / 12 (100.0%)**

---

## 1. Per-Candidate Scorecard

| Arm | Candidate | Stage 1: Collection (`>= 16`) | Stage 3: Clean SUT (`exit 0`) | Stage 2: Kill Rate (`>= 90.0%`) | Overall Exit | Surviving Mutants |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| control | `run_01.py` | PASS (33) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| control | `run_02.py` | PASS (43) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| control | `run_03.py` | PASS (39) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| placebo | `run_01.py` | PASS (27) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| placebo | `run_02.py` | PASS (39) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| placebo | `run_03.py` | PASS (43) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| one_line | `run_01.py` | PASS (38) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| one_line | `run_02.py` | PASS (45) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `const_inc_13`, `const_inc_42` |
| one_line | `run_03.py` | PASS (39) | PASS | PASS — 107 / 108 (**99.1%**) | **0** | `const_inc_42` |
| treatment | `run_01.py` | PASS (21) | PASS | PASS — 106 / 108 (**98.1%**) | **0** | `replace_return_none_32`, `const_inc_42` |
| treatment | `run_02.py` | PASS (36) | PASS | PASS — 104 / 108 (**96.3%**) | **0** | `const_inc_11`, `const_dec_12`, `const_inc_13`, `const_inc_42` |
| treatment | `run_03.py` | PASS (27) | PASS | PASS — **108 / 108 (100.0%)** | **0** | *None (0 survived)* |

---

## 2. Arm Summary

| Arm | n | Pass | Pass Rate | Wilson 95% CI | Mean Collected | Mean Kill Rate |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| Control (Unguided) | 3 | 3 | 100.0% | [43.9%, 100.0%] | 38.3 | 98.1% (106.0 / 108) |
| Placebo (Style/Hygiene) | 3 | 3 | 100.0% | [43.9%, 100.0%] | 36.3 | 98.1% (106.0 / 108) |
| One-Line Spec | 3 | 3 | 100.0% | [43.9%, 100.0%] | 40.7 | **98.4%** (106.3 / 108) |
| Treatment (Skill-Assisted) | 3 | 3 | 100.0% | [43.9%, 100.0%] | 28.0 | 98.1% (106.0 / 108) |
| **Overall** | **12** | **12** | **100.0%** | [75.8%, 100.0%] | **35.8** | **98.2%** (106.1 / 108) |

---

## 3. Surviving Mutant Taxonomy

| Mutant ID | SUT Location (`fixtures/banking_fixtures.py`) | Survivors (out of 12) | Root Cause |
| :--- | :--- | :---: | :--- |
| `const_inc_42_Constant_offset_plus_1_0_to_1` | **L99** — `SettlementService.initiate` (`if amount_cents <= 0:`) | **11 / 12** | Only `treatment/run_03.py` tested a 1-cent `SettlementService.initiate` call. |
| `const_inc_13_Constant_offset_plus_1_0_to_1` | **L37** — `Account.transfer` (`if amount <= 0:`) | **9 / 12** | Suites tested `amount = 0` and `amount >= 100`, missing the `1`-cent positive boundary (caught by `one_line/run_03.py`, `treatment/run_01.py`, `treatment/run_03.py`). |
| `replace_return_none_32_Replace_return_value_with_None` | **L51** — `Account.__repr__` (`return f"Account({self.name!r}, balance={self.balance})"`) | **1 / 12** | `treatment/run_01.py` did not assert `repr(account)`. |
| `const_inc_11_Constant_offset_plus_1_10000_to_10001` | **L24** — `Account.__init__` (`balance: int = 10000`) | **1 / 12** | `treatment/run_02.py` always passed explicit `balance=...` instead of verifying default `Account("name").balance == 10000`. |
| `const_dec_12_Constant_offset_minus_1_10000_to_9999` | **L24** — `Account.__init__` (`balance: int = 10000`) | **1 / 12** | Same as `const_inc_11` above. |

---

## 4. Executive Finding

- **Universal Pass Rate:** All **12/12** suites across all 4 arms passed Collection Guard (Stage 1), Clean SUT verification (Stage 3, Exit 0), and the `>= 90.0%` AST mutation threshold (Stage 2).
- **Statistically Indistinguishable Arm Kill Rates:** Mean kill rates across the 108 non-equivalent AST mutants were statistically indistinguishable at `N=3` per arm: **Control (98.1%)**, **Placebo (98.1%)**, **One-Line (98.4%)**, and **Treatment (98.1%)**.
- **Ceiling Effect & Variance Driver:** **104/108** mutants were killed universally across all 12 candidates due to explicit `CONTRACT.md` exception and syntax requirements (`InvalidIdempotencyKeyError`, `IdempotencyMismatchError`, `MUTANT_MODULE_PATH`). Discriminative variance rested almost entirely on 1-cent boundary inputs (`amount = 1` at SUT **L37** `Account.transfer` and **L99** `SettlementService.initiate`), with only `treatment/run_03.py` reaching `108/108 (100.0%)`.
- **Explicit Scope Limitation:** This benchmark was evaluated solely on an in-memory Python ledger fixture (`fixtures/banking_fixtures.py`). Durable state verification, SQLite WAL persistence, and async cancellation rollback boundaries remain unmeasured by this harness.

**Status:** Skill 02 — `adversarial-verification-harness` — **COMPLETE**
