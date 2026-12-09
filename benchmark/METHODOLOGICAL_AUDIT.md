# Methodological Audit — `ai-production-skills` Evaluation Framework

- **Date:** 2026-11-30
- **Scope:** Forensic audit of Skill 01 (`concurrency-and-resource-bounds`) and Skill 02 (`adversarial-verification-harness`) benchmark designs, oracles, runners, and empirical conclusions.
- **Purpose:** Establish immutable experimental invariants before executing Skill 03 (`untrusted-boundaries-and-auth`) and any future skill evaluations.

---

## 1. Five Foundational Biases Identified

### Bias 1 — Specification Leakage (`CONTRACT.md` Asymmetry)
In Skill 01 and Skill 02, `CONTRACT.md` front-loaded explicit implementation mechanisms (`WAL`, `BEGIN IMMEDIATE`, `BoundedH11Protocol`, `MUTANT_MODULE_PATH`, `InvalidIdempotencyKeyError`, `IdempotencyMismatchError`, exact byte caps, and exact timeout values) to **all** arms — including Control. When every arm receives the exact engineering blueprint in the contract, frontier models can comply without auxiliary skill guidance, creating a **ceiling effect** that masks any treatment signal and confounds specification-following with skill-guided architectural judgment.

### Bias 2 — Oracle Softening and SUT-Tuning
During Skill 01 and Skill 02 iterations, oracles and SUTs were modified mid-experiment in response to observed candidate failures:
- **Skill 01:** `attacks/transfer_oracle.py` temporarily accepted TCP resets (`RST-on-cap`, `status == 0`) as a passing T2b outcome before being reverted to strict `HTTP 413`.
- **Skill 02:** `fixtures/banking_fixtures.py` was modified mid-benchmark to raise `InvalidIdempotencyKeyError` and `IdempotencyMismatchError` specifically to unmask surviving `BoolOpInvert` mutants (`[058]`, `[075]`, `[103]`).
Modifying the oracle or SUT after inspecting candidate failures invalidates cross-run comparisons and risks overfitting the benchmark to known failure modes.

### Bias 3 — Prompt-Feeding Shortcuts
Passing mutant IDs, exact surviving line numbers, or targeted boundary hints (e.g., `"test amount = 1"`) into treatment or one-line prompts leaks oracle internals into candidate generation. Any resulting kill-rate improvement measures prompt memorization rather than generalizable verification skill transfer.

### Bias 4 — Inverted Runner Pipeline
In the initial `attacks/run_skill02_benchmark.py` pipeline, **Stage 2 (AST Mutation Engine)** executed *before* **Stage 3 (Clean SUT Verification)**. When pre-hardening suites failed on the modified clean SUT (`Stage 3 == FAIL`), `pytest` exited non-zero on every mutant as well, producing **false `108/108 (100.0%)` vacuous kill scores** for broken test suites.

### Bias 5 — Scope Mismatch
Skill 02's `SKILL.md` teaches durable-state verification (SQLite WAL commits, persistent files), async cancellation rollback, and multi-thread TOCTOU race stress. However, the Skill 02 benchmark SUT (`fixtures/banking_fixtures.py`) is a **synchronous, in-memory dictionary ledger**. Consequently, the harness could only measure in-memory unit assertions and AST mutation kills — leaving durable persistence, WAL atomicity, and async cancellation completely unmeasured.

---

## 2. Ten Critical Flaws

1. **Inverted verification logic and swallowed exceptions in tests:** `try/except` blocks that pass when no exception is raised, or bare `except Exception: pass` patterns that silently mask broken assertions.
2. **SUT lifecycle and dirty state bleed across test cases:** Shared module-level state or un-reset database/filesystem fixtures leaking between test functions, causing order-dependent passes or failures.
3. **Pseudo-concurrency masking:** Sequential synchronous calls (or single-process thread pools against GIL-bound or uncontended mocks) masquerading as multi-process race stress.
4. **Deterministic attack sequences and static call orders:** Fixed attack ordering and static payloads allow brittle implementations to pass via incidental ordering rather than true invariant enforcement.
5. **Transport drops and unhandled `500`s misinterpreted as secure boundary rejections:** Treating `status == 0` (TCP RST / socket drop) or `HTTP 500` as bounded rejection instead of requiring explicit RFC-compliant `4xx`/`503` responses.
6. **AST mutation denominator distortion and semantic equivalence blindness:** Retaining functional no-ops (e.g., `return None -> return None`) in the mutation denominator distorts kill-rate percentages until pruned at AST generation or bytecode triage.
7. **Synthetic string matching substituted for OS-level filesystem verification:** Checking path traversal or boundary rules via string-prefix checks on mock strings rather than real OS `Path.resolve()` / `is_relative_to()` / symlink / ADS resolution.
8. **Omission of real physical resource auditing:** Evaluating memory or socket bounds via mock counters instead of measuring actual OS process-tree RSS growth and open file/socket handle leaks.
9. **Uncontrolled prompt drift and adjective coaching:** Iteratively adding ad-hoc directives or emphasis adjectives to prompts across runs, making arms non-reproducible and non-comparable.
10. **Post-hoc rationalization of null and unexpected results:** Explaining away `0/20` or `12/12` ceiling outcomes with untested hypotheses (e.g., claiming ASGI cannot stream `413` before empirically verifying stream-drain behavior with `test_asgi_stream.py`).

---

## 3. Frozen Benchmark Invariants (All Future Skills)

Every future skill benchmark (starting with Skill 03 — `untrusted-boundaries-and-auth`) **MUST** enforce all five invariants:

- **Rule 1 — Immutable Experimental Triad:** The SUT, `CONTRACT.md`, and Oracle/Runner are versioned and **frozen before candidate generation begins**. Zero mid-experiment edits to the SUT, contract, or oracle are permitted once any candidate is generated.
- **Rule 2 — Statistical Power (`N >= 8`):** Minimum sample size of **`N >= 8` independent candidates per arm**, with pre-declared statistical tests (e.g., Wilson 95% CIs and Fisher's exact / Mann-Whitney U test) specified prior to running the matrix.
- **Rule 3 — Fail-Fast Clean Verification Gate:** Clean SUT verification (**Stage 3**) **must** execute and pass (`exit 0`) *before* any adversarial attack or AST mutation testing begins. Any candidate failing the clean baseline aborts immediately with `0` mutants/attacks credited.
- **Rule 4 — Physical Resource & Durable State Assertions:** All persistence, concurrency, and resource-bound claims must be verified against **real OS artifacts** (real SQLite/disk files, real OS processes/handles, real process-tree RSS, real filesystem symlinks/paths) — never mocked substitutes.
- **Rule 5 — Zero Prompt Asymmetry:** Public task requirements are strictly confined to `CONTRACT.md` (which specifies behavioral outcomes, not implementation internals). All arms receive the exact same `CONTRACT.md`; the only independent variable is the presence of the `SKILL.md` (Treatment), a one-line directive (One-Line), or neutral style hygiene (Placebo).
