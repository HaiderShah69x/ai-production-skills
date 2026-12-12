# AI Production Skills

An executable, adversarial benchmark suite for AI-generated code.

## Repository Vision

AI coding agents optimize for "happy path" syntax and pass superficial tests with mocked assertions while failing under true adversarial pressure. They produce code that compiles, returns correct outputs for golden inputs, and exits with code 0 — yet silently breaks under concurrent load, malicious payloads, boundary escapes, and privilege escalation vectors that any production deployment will face.

This repository defines a standard to expose those gaps: **every skill pairs an executable `SKILL.md` specification with a dual-target benchmark harness (`vulnerable_app` vs `hardened_app`) and an adversarial runner that verifies attack detection and failure modes.** The vulnerable target embodies the defects that default AI agents produce. The hardened target implements the invariants the skill mandates. The runner proves the difference is real, measurable, and reproducible.

## Implemented Skills Matrix

| Skill | Target Defects | Hardened Invariants |
|-------|---------------|---------------------|
| **01 — `concurrency-and-resource-bounds`** 🧪 experimental | Lost-update race conditions, unbounded request bodies, slow or idle connections, duplicate processing of retried requests. | A tested runbook plus a black-box probe for Python HTTP handlers. No measured effect on agent-written code yet; see [Skill 01 status](#skill-01-status). |
| **02 — `adversarial-verification-harness`** 🚧 | Mocked assertions, swallowed exception anti-patterns, test-skipping evasion, float precision drift in financial calculations. | Rebuild in progress. Figures below are from an earlier version and are not re-verified. Native `pytest` test suites, integer-cent currency units, Stage 1 Collection Guard (exit code 2 if test count < 16), Stage 3 Clean SUT Gate, Stage 2 Dynamic AST Mutation Engine (>= 90% kill score across 108 semantic mutants). **Benchmark complete 2026-11-30: 12/12 passed Clean SUT (Exit 0); arm kill rates indistinguishable — Control 98.1%, Placebo 98.1%, One-Line 98.4%, Treatment 98.1% (104/108 killed universally; variance driven by 1-cent boundary inputs at SUT L37/L99). Scope limited to in-memory fixture (durable WAL & async cancellation unmeasured). See [`benchmark/harness_task/RESULTS.md`](benchmark/harness_task/RESULTS.md).** |
| **03 — `untrusted-boundaries-and-auth`** | Horizontal/vertical IDOR, cross-tenant resource leakage, directory junction / symlink boundary escapes, Windows NTFS Alternate Data Streams (`file.txt:stream`), nested dictionary mass-assignment privilege escalation. | Rebuild in progress. Figures below are from an earlier version and are not re-verified. Cryptographically verified session-bound compound scoping (`tenant_id` + `owner_id`), canonical path resolution (`resolve()` + `is_relative_to()`), colon-rejection on filename boundaries, recursive nested schema allowlists (`ALLOWED_SCHEMA`). |

## Skill 01 status

**What it is:** a runbook ([`SKILL.md`](skills/concurrency-and-resource-bounds/SKILL.md)) and a black-box probe ([`bounds_probe.py`](skills/concurrency-and-resource-bounds/scripts/bounds_probe.py)) for Python HTTP handlers.

**What has been checked:**
- The probe catches a deliberately leaky server.
- It has run on Windows, and on Linux behind nginx with uvicorn and FastAPI.

**What has not been shown:** there is **no evidence yet that the skill improves agent-written code**. In two A/B pilots (two tasks, 10 apps each, written by Claude Opus 5.5, plus a Claude Haiku 5.5 run on the first task), apps written **without** the skill already passed every behaviour check used to score them. The with-skill arm was therefore not run. Ten passes out of ten still allows a true failure rate of up to about 25 percent. The pilot harnesses are not published in this repository.

**What the probe does not cover:** it tests request ingress and idempotency only. It does not test outbound calls, cancellation or shutdown. Its race check sends from one process.

An earlier benchmark also found no measurable benefit from the skill on its task (historical reconstruction, not re-verified): [`benchmark/skill01_rebuild/RESULTS.md`](benchmark/skill01_rebuild/RESULTS.md).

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
