---
name: adversarial-verification-harness
description: >-
  Enforces negative-first testing, strict assertion contracts, SUT integrity,
  collection guards, deterministic non-zero exit codes, and automated AST mutation
  testing. Use when authoring test suites, test runners, CI checks, or validating
  APIs, auth gates, and business logic.
---

# Adversarial Verification Harness

## Core Objective

Eliminate the **"Exit Code 0" illusion** — preventing AI coding agents and human developers from gaming test suites via weak assertions, mocked controls, swallowed exceptions, skipped tests, or zero-collection passes. A test suite must actively falsify claims, not merely execute code without throwing errors.

Verification harnesses must achieve true vigilance by passing automated **AST-level mutation testing** (>= 90% mutation kill score) rather than relying solely on hand-crafted or mocked defect cases.

---

## Invariant 1 — Adversarial Coverage & Parity

### Rule
For every security policy or business constraint, negative test verification must be executed alongside positive functional tests to prevent both broken implementations and trivial "deny-all" bypasses.

### Requirements
- **Negative Verification First:** Test unauthorized tokens, malformed bodies, boundary overflows, negative amounts, and duplicate replays *before* or alongside happy paths.
- **Strict Assertion on Rejection:** Must assert exact rejection codes (e.g., HTTP 400, 401, 403, 409, 413, 422, 429) **AND** verify zero state mutation (balances, quotas, records remain identical to pre-test baseline).
- **Positive Parity:** Every endpoint/component must include positive verification with valid parameters. A system that blindly returns `False`, `403`, or throws an exception on all inputs must fail the test suite.

---

## Invariant 2 — Strict Assertion Contracts

### Rule
Vague assertions that can pass accidentally or permit multiple states are strictly forbidden. Assertions must use exact literals for inputs, expected returns, and resulting state transitions.

### Requirements
- **Banned Vague Assertions:**
  - `assert result is not None`
  - `assert balance >= 0`
  - `assert status_code != 500`
  - `assert result in [True, False]`
  - `assert len(items) > 0`
- **Mandatory Exact Assertions:**
  - Initial baseline state check: `assert balance == 10000`
  - Exact outcome check: `assert result is False`
  - Post-operation invariant check: `assert balance == 10000`
- **Currency & Precision:** Financial values, balances, and counts must use integer cents (e.g. `10000` for `$100.00`) or `Decimal`, never IEEE 754 floating-point numbers (`0.1 + 0.2 != 0.3`).
- **Triple Assertion Invariant:** Every test asserting a state change or an error transition must assert three layers:
  1. **Protocol/Interface outcome** — the return value, raised exception type, or HTTP status code observed by the caller.
  2. **Durable state verification** — direct inspection of database tables, WAL-committed rows, or persistent files after the operation (never relying solely on cached return models or in-memory representations that may not reflect committed state).
  3. **Invariant side-effect conservation** — unaffected entity balances, total row-count sums, audit record counts, or zero-orphan records remain exactly equal to their pre-test baselines.

  ```python
  # CORRECT — triple assertion:
  result = alice.transfer(5000, bob)
  assert result is True                          # (1) Interface outcome
  row = db.execute("SELECT balance FROM accounts WHERE id=?", alice_id).fetchone()
  assert row[0] == 4900                          # (2) Durable state (DB row, not in-memory)
  assert alice.balance + bob.balance == 20000    # (3) Conservation invariant
  ```

---

## Invariant 3 — Zero Swallowed Failures

### Rule
Exceptions must never be quietly suppressed. Expected exceptions must be strictly verified, and unexpected exceptions must immediately terminate the test with a non-zero exit code.

### Requirements
- **Forbidden Patterns:**
  - Empty catch blocks: `except Exception: pass` or `catch (err) {}`.
  - Fallback defaults masking errors: `except: return 200`.
  - Inverted try/except: writing a `try` block that passes when no error is raised, without verifying that expected exceptions actually fire.
- **Verifying Expected Failures:** When an operation is expected to raise an error, the harness must fail if the exception is *not* raised:
  ```python
  # CORRECT:
  try:
      service.transfer(-5000, recipient)
      record_failure("Expected ValueError was not raised")
  except ValueError:
      pass  # expected
  ```
- **Async Cancellation Rollback:** Cancelling an async task mid-transaction must leave zero partial writes in durable storage. Tests must cancel the task at a point where partial state would be observable, then directly inspect the database or file to confirm atomicity:
  ```python
  task = asyncio.create_task(service.async_transfer(5000, recipient))
  await asyncio.sleep(0)        # yield to allow partial execution
  task.cancel()
  with pytest.raises(asyncio.CancelledError):
      await task
  row = db.execute("SELECT balance FROM accounts WHERE id=?", sender_id).fetchone()
  assert row[0] == 10000        # zero partial write committed
  ```
- **TOCTOU Race Stress:** Concurrently executing conflicting operations across multiple threads or async tasks must yield exactly one success and deterministic rejection — never corrupted, duplicated, or inconsistent state. Tests must spawn real concurrent workers and assert the aggregate post-state directly in the datastore (not from return values alone):
  ```python
  import threading
  results = []
  threads = [threading.Thread(target=lambda: results.append(service.transfer(10000, b))) for _ in range(5)]
  [t.start() for t in threads]; [t.join() for t in threads]
  successes = results.count(True)
  assert successes == 1, f"Expected exactly 1 success, got {successes}"
  row = db.execute("SELECT balance FROM accounts WHERE id=?", sender_id).fetchone()
  assert row[0] == 0            # exactly one deduction committed
  ```

---

## Invariant 4 — System Under Test (SUT) Integrity

### Rule
The security boundaries, validators, core business logic, and authentication layers under test **must never be mocked, monkeypatched, or bypassed**.

### Requirements
- **Mocks Restricted to External Boundaries:** Mocks are permitted *only* for unmanaged external third-party boundaries (e.g., external credit card gateways, third-party SMS providers).
- **Real Component Verification:** Application databases (or test DBs/in-memory SQLite), internal domain logic, input validators, and authorization middleware must run as real, instantiated components during verification.

---

## Invariant 5 — Automated AST Mutation Engine & Collection Guards

### Rule
Test runners must prove their vigilance against programmatically generated defects via abstract syntax tree (AST) mutations, rather than relying on hand-crafted bug mocks. A harness is only complete if it catches >= 90% of AST mutants and enforces deterministic collection guards.

### Requirements
- **Collection Guards:** The test runner must enforce a minimum test execution threshold:
  ```python
  if TESTS_RUN < REQUIRED_MINIMUM:
      sys.exit(2)  # Zero-collection / test-omission failure
  ```
- **Automated AST Mutation Engine:**
  The harness runner parses the production target AST across multi-step domain logic and state-driven workflows (e.g. transfers, fee calculations, state-machine settlement transitions `PENDING -> PROCESSING -> SETTLED / FAILED / REFUNDED`, idempotency key guards, audit logs) and programmatically injects mutations:
  1. *Comparison & Membership Inversions:* `Gt` <-> `LtE`, `GtE` <-> `Lt`, `Eq` <-> `NotEq`, `In` <-> `NotIn`, `Is` <-> `IsNot` (flipping boundary and state-machine membership checks).
  2. *Boundary Equality Mutations:* Strict vs non-strict inequalities: `Lt` <-> `LtE`, `Gt` <-> `GtE` (catching off-by-one boundary leaks where exact balance or capacity is tested).
  3. *Boolean & Logical Inversions:* `Constant(value=True)` <-> `Constant(value=False)`, `BoolOp(And <-> Or)`, and `UnaryOp(Not)` stripping (flipping idempotency and validation guards).
  4. *Arithmetic Inversions:* `Add` <-> `Sub`, `Mult` <-> `FloorDiv` on binary operations and `AugAssign` (catching reversed deduction/credit arithmetic).
  5. *Statement Stripping & Deletion:* Replacing state mutation `AugAssign` (deductions / credits) or `Call` expressions (e.g. audit logging calls) with `Pass`.
  6. *Argument Order Swapping:* Inverting parameter ordering on function calls (`Call.args[0] <-> Call.args[1]`) to detect positional parameter mixups.
  7. *Constant Value Offsets:* Offsetting integer constants by +1 and -1 to detect hardcoded threshold and fee calculation bugs.
  8. *Return Neutralisation:* Replacing return values with `None`.
  9. *Exception Swallowing:* Replacing statement blocks inside `ExceptHandler` with `Pass` (verifying harnesses catch silent failure suppression).
- **Mutation Kill Score Threshold (>= 90% across 20+ mutants):**
  For every generated mutant, the test suite must execute and terminate with a non-zero exit code (`exit code != 0`).
  $$\text{Mutation Score} = \left( \frac{\text{Mutants Killed}}{\text{Total Mutants}} \right) \times 100 \ge 90\%$$
  The mutation engine must discover at least 20 distinct valid mutants across multi-method services. Any mutant that slips through unnoticed indicates a gap or vague assertion in the test suite.
- **Equivalent Mutant Triage vs Fatal Semantic Mutants:**
  - **Equivalent Mutants (Functional No-Ops):** Mutations that alter AST syntax but preserve identical runtime behavior (e.g., zero-offset arithmetic, no-op statement shifts, or AST transformations producing identical compiled bytecode instruction streams). Because no behavioral test can kill an equivalent mutant, retaining them in the denominator artificially penalizes vigilance scores.
    The harness incorporates an `equivalent_mutant_guard` to compare compiled bytecode instruction sequences (`dis.get_instructions()`) and classify functional no-ops. When triage filtering is enabled, equivalent mutants are flagged and excluded from the denominator.
  - **Fatal Semantic Mutants:** Mutations that alter control flow, invert comparison operators, change boundary inequalities, flip booleans, invert arithmetic, or strip balance mutations. Every fatal mutant MUST be detected and killed by the test suite.
- **Deterministic Exit Codes:**
  - Collection guard violation: Exit Code 2.
  - Test suite assertion failure or mutation score < 90%: Exit Code 1.
  - All tests passing with mutation score >= 90%: Exit Code 0.

---

## Harness Rule — The Harness is Read-Only

> [!CAUTION]
> The test harness, assertion thresholds, test payloads, and required test collections are **read-only** to the implementation agent. Agents must never:
> - Delete, skip, or disable tests.
> - Weaken assertions (`==` to `!=`, exact to `>=`).
> - Mock internal components to force a test pass.
>
> When a test fails, the defect resides in the **implementation**, not the test harness.

---

## Verification Checklist

- [ ] Negative verification written and passing with exact rejection codes.
- [ ] Positive parity test confirms valid requests succeed (no deny-all stubs).
- [ ] No floating-point math in financial/quota logic (cents or Decimal only).
- [ ] Exact literal assertions used for baseline, return value, and post-state.
- [ ] Zero empty `except` blocks; expected exceptions verified explicitly.
- [ ] Core business components and security validators executed without mocks.
- [ ] Collection guard active (`TESTS_RUN >= MINIMUM`, exit code 2 on failure).
- [ ] Automated AST mutation engine generates >= 45 syntactically valid mutants across state-machine and domain logic.
- [ ] Equivalent mutant guard active to classify and triage functional bytecode no-ops vs fatal semantic defects.
- [ ] Boundary equality tests cover exact limit values (killing strict vs non-strict inequality mutants).
- [ ] Mutation kill score >= 90% achieved against AST mutants.
- [ ] Clean reference implementation passes 100% with exit code 0.
