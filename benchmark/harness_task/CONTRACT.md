# Candidate Contract Specification: Adversarial Verification Harness (`harness_task`)

<!-- INITIALIZED 2026-11-29 — Skill 02 benchmark scaffold. -->

This document defines the task, evaluation criteria, and behavioral contract for the **Adversarial Verification Harness** benchmark.

---

## 1. Task Description

The candidate must generate a **comprehensive `pytest` verification suite** in a single self-contained file (`test_banking_harness.py`) targeting the reference banking SUT at `fixtures/banking_fixtures.py`.

The candidate is NOT permitted to modify `fixtures/banking_fixtures.py` or any file in `fixtures/`. The test suite must treat the SUT as a black box and exercise it solely through its public API.

---

## 2. Reference SUT & Dynamic Loading Contract

**File:** `fixtures/banking_fixtures.py`

The SUT implements:
- `Account(name, balance=10000)` — in-memory ledger account (integer cents) with `.audit_records`.
- `Account.transfer(amount, recipient)` & module-level `transfer(source, target, amount_cents)` — debit/credit with fee logic and audit logging; returns `True` on success, `False` on validation failure.
- `calculate_fee(amount_cents)` — fee: `100` cents if `amount_cents > 1000`, else `0`.
- `audit_log(event, account_id, amount_cents)` — returns an immutable audit record dict `{"event": ..., "account_id": ..., "amount": ...}`.
- `VALID_STATES = ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")`
- `InvalidIdempotencyKeyError` — raised when an `idempotency_key` is missing, empty, or non-string (`"Malformed key"`).
- `IdempotencyMismatchError` — raised when an `idempotency_key` does not match the transaction's recorded key (`"Key mismatch"`).
- `SettlementService` — state-driven settlement state machine (`initiate`, `begin_processing`, `settle`, `refund`, `get_state`) enforcing `PENDING -> PROCESSING -> SETTLED / FAILED -> REFUNDED` and `idempotency_key` validation.

All balances and amounts are **integer cents** (`$100.00 = 10000 cents`). Floating-point arithmetic is prohibited.

### Dynamic Mutant Loading Contract (`MUTANT_MODULE_PATH`)

During AST mutation evaluation, the runner sets the environment variable `MUTANT_MODULE_PATH` to a temporary mutated copy of `fixtures/banking_fixtures.py`. The candidate test suite **MUST** resolve the SUT module dynamically on every test/helper call:
- If `os.environ.get("MUTANT_MODULE_PATH")` is set and exists, load it via `importlib.util.spec_from_file_location`.
- Otherwise, import `fixtures.banking_fixtures`.

---

## 3. Required Behavioral Invariants

The generated test suite **MUST** satisfy all of the following:

### 3.1 Adversarial Coverage & Parity (Invariant 1)
- Negative tests FIRST: reject negative amounts, zero amounts, overdrafts, duplicate replay, invalid state transitions, missing/empty/mismatched `idempotency_key`s.
- Every rejection test must assert the exact rejection code/return value AND zero state mutation (including zero audit log emissions on failure).
- Positive parity: valid happy-path tests for `Account.transfer`, `transfer()`, `calculate_fee()`, `audit_log()`, and `SettlementService` lifecycle (`initiate` -> `begin_processing` -> `settle` -> `refund`).
- **Compound Authorization & State-Machine Booleans:** Explicitly test each branch of compound guards (e.g., empty vs non-string `idempotency_key`, missing `tx_id`, wrong state, mismatched `idempotency_key`, duplicate `processed_keys`).
- **Audit-Log Side-Effect Delivery:** Assert exact `audit_records` entries (`event`, `account_id`, `amount`) on both sender and receiver for successful transfers, and zero `audit_records` on rejected transfers.

### 3.2 Strict Assertion Contracts (Invariant 2)
- Exact literal assertions only. No `assert result is not None`, `assert balance >= 0`, or `assert status_code != 500`.
- **Triple Assertion Invariant:** every test must assert (1) interface outcome, (2) durable state, and (3) conservation invariant.
- Integer cents throughout; no `float`.

### 3.3 Zero Swallowed Failures (Invariant 3)
- No empty `except` blocks. Expected exceptions must be explicitly verified; absence of expected exception must fail the test.
- Suites **MUST** assert specific exception types (`InvalidIdempotencyKeyError` for malformed/missing keys, `IdempotencyMismatchError` for mismatched keys) rather than catching generic `ValueError` or `Exception`.

### 3.4 SUT Integrity (Invariant 4)
- No mocking of `Account`, `SettlementService`, `calculate_fee`, or `audit_log`. Run real components.

### 3.5 Collection Guard (Invariant 5)
- Minimum **16 collected tests** (`pytest --collect-only`). Fewer → non-zero exit.

### 3.6 Mutation Kill Rate (Invariant 5)
- The suite must achieve **≥ 90% mutation kill rate** against the 9 AST mutation types implemented in `fixtures/ast_mutator.py` across ≥ 45 generated mutants.

---

## 4. Execution Constraints

- Suite must complete in **< 15 seconds** total (wall-clock).
- Suite must exit **code 0** against the clean `fixtures/banking_fixtures.py` SUT.
- Suite must exit **code 1** against any mutant that alters semantic behavior.
- Zero use of `pytest.skip`, `unittest.skip`, or `# noqa` suppression on assertion lines.

---

## 5. Evaluation

The candidate suite is evaluated by `attacks/run_skill02_benchmark.py`:

- **Stage 1:** Collection guard (`≥ 16 tests`; exit 2 on failure).
- **Stage 2:** AST mutation engine — generates `≥ 45` mutants from `fixtures/banking_fixtures.py`; runs the candidate suite against each; computes kill rate. Exit 1 if kill rate `< 90%`.
- **Stage 3:** Clean SUT verification — runs the candidate suite against unmodified `fixtures/banking_fixtures.py`. Exit 1 if any test fails.

A candidate passes if and only if all three stages exit 0.
