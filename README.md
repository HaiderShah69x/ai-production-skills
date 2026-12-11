# AI Production Skills

An executable, adversarial benchmark suite for AI-generated code.

## Repository Vision

AI coding agents optimize for "happy path" syntax and pass superficial tests with mocked assertions while failing under true adversarial pressure. They produce code that compiles, returns correct outputs for golden inputs, and exits with code 0 — yet silently breaks under concurrent load, malicious payloads, boundary escapes, and privilege escalation vectors that any production deployment will face.

This repository defines a standard to expose those gaps: **every skill pairs an executable `SKILL.md` specification with a dual-target benchmark harness (`vulnerable_app` vs `hardened_app`) and an adversarial runner that verifies attack detection and failure modes.** The vulnerable target embodies the defects that default AI agents produce. The hardened target implements the invariants the skill mandates. The runner proves the difference is real, measurable, and reproducible.

## Implemented Skills Matrix

| Skill | Target Defects | Hardened Invariants |
|-------|---------------|---------------------|
| **01 — `concurrency-and-resource-bounds`** ✅ | Lost-update race conditions (check-then-act) under multi-process load, unbounded payload ingress, idle socket resource exhaustion, slow-drip connection leakage. | SQLite WAL-mode atomic updates, bounded body ingress (`413`), `2.0s` read / `4.0s` absolute request deadlines, and `30`-slot connection pool backpressure (`503`). Verified on Windows (Python 3.14): `30/30` hardened passes (`0` crashes), `30/30` vulnerable race detections, and `4.18s` header-drip cutoff. Historical reconstruction conclusion (not re-verified): no measurable benefit was detected from the skill on that task; see [`benchmark/skill01_rebuild/RESULTS.md`](benchmark/skill01_rebuild/RESULTS.md). |
| **02 — `adversarial-verification-harness`** 🚧 | Mocked assertions, swallowed exception anti-patterns, test-skipping evasion, float precision drift in financial calculations. | Rebuild in progress. Figures below are from an earlier version and are not re-verified. Native `pytest` test suites, integer-cent currency units, Stage 1 Collection Guard (exit code 2 if test count < 16), Stage 3 Clean SUT Gate, Stage 2 Dynamic AST Mutation Engine (>= 90% kill score across 108 semantic mutants). **Benchmark complete 2026-11-30: 12/12 passed Clean SUT (Exit 0); arm kill rates indistinguishable — Control 98.1%, Placebo 98.1%, One-Line 98.4%, Treatment 98.1% (104/108 killed universally; variance driven by 1-cent boundary inputs at SUT L37/L99). Scope limited to in-memory fixture (durable WAL & async cancellation unmeasured). See [`benchmark/harness_task/RESULTS.md`](benchmark/harness_task/RESULTS.md).** |
| **03 — `untrusted-boundaries-and-auth`** | Horizontal/vertical IDOR, cross-tenant resource leakage, directory junction / symlink boundary escapes, Windows NTFS Alternate Data Streams (`file.txt:stream`), nested dictionary mass-assignment privilege escalation. | Rebuild in progress. Figures below are from an earlier version and are not re-verified. Cryptographically verified session-bound compound scoping (`tenant_id` + `owner_id`), canonical path resolution (`resolve()` + `is_relative_to()`), colon-rejection on filename boundaries, recursive nested schema allowlists (`ALLOWED_SCHEMA`). |

## Reproduction Commands

### Setup

```bash
pip install -r requirements.txt
```

### Skill 01 — Concurrency & Resource Bounds Benchmark

```bash
python attacks/run_attacks_inline.py --target fixtures/vulnerable_app.py
python attacks/run_attacks_inline.py --target fixtures/hardened_app.py
python tests/header_drip_test.py
```

Exit codes for `run_attacks_inline.py`: `0` = all checks passed, `1` = a check failed, `2` = inconclusive (invariants held, but the full success quota was not reached after 3 attempts).

> **Known `requests` limit:** Python `requests` cannot enforce a total deadline against a server trickling response headers (`7.63s` vs `2s` deadline in `skills/concurrency-and-resource-bounds/tests/p1_gate/check_outbound.py`).

### Skill 02 — Harness Mutation Matrix Benchmark

```bash
python attacks/run_skill02_benchmark.py
```

### Skill 03 — Auth & Boundary Benchmark

```bash
python attacks/run_skill03_benchmark.py
```

## Benchmark Invariant

A skill is only considered complete if all three conditions hold:

1. **Vulnerable target fails ≥ 80% of security test cases.** The adversarial runner must confirm that the default (AI-generated) implementation is exploitable under the attack suite.
2. **Hardened target passes 100% of test cases without mock overrides.** Every invariant defined in the `SKILL.md` must hold under real adversarial pressure — no mocked controls, no swallowed exceptions, no skipped assertions.
3. **Collection guard catches test tampering or skipped decorators (Exit Code 2).** If the test suite collects fewer tests than the minimum threshold, the runner terminates with exit code 2 before evaluation begins, preventing silent evasion through removed or disabled tests.

## Empirical Integrity & Methodology Audit

For a forensic analysis of the 5 foundational biases, 10 critical flaws, and the 5 frozen experimental invariants governing all future skill benchmarks, see [`benchmark/METHODOLOGICAL_AUDIT.md`](benchmark/METHODOLOGICAL_AUDIT.md).
