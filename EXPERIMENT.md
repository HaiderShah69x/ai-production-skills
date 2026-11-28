# Experiment Protocol: Skill 01 Baseline Pilot (`concurrency-and-resource-bounds`)

This document pre-registers the experimental protocol for evaluating the causal impact of `skills/concurrency-and-resource-bounds/SKILL.md` on LLM-generated backend HTTP services under adversarial concurrency and resource exhaustion.

---

## 1. Hypothesis

- **Primary Hypothesis ($H_1$):** Providing `skills/concurrency-and-resource-bounds/SKILL.md` to a frontier LLM significantly increases candidate implementation pass rates against adversarial resource exhaustion and race condition test suites compared to an unguided functional prompt.
- **Null Hypothesis ($H_0$):** There is no statistically or practically meaningful difference in adversarial pass rates between candidate implementations generated with `SKILL.md` and those generated from the unguided functional specification alone.

---

## 2. Experimental Arms (10 vs 10 Pilot)

A balanced two-arm pilot with $N = 10$ independent candidate generations per arm ($20$ total runs):

- **Control Arm (Unguided, $N = 10$):**
  - The model receives only the functional task specification (API routes, schema/behavioral expectations, and runtime environment constraints).
- **Treatment Arm (Skill-Assisted, $N = 10$):**
  - The model receives the identical functional task specification plus the exact markdown contents of `skills/concurrency-and-resource-bounds/SKILL.md`.

---

## 3. Controlled Variables

- **Target Task:** Build a standalone Python HTTP inventory checkout service exposing:
  - `POST /buy` — atomic inventory reservation/checkout
  - `GET /stock` — current stock state (`remaining`, `sold`)
  - `POST /upload` — payload ingestion endpoint
- **Evaluation Harness:** `attacks/run_attacks_inline.py` executed against each candidate implementation, measuring:
  - **Attack A:** Multi-process atomic check-and-act concurrency (`50` distinct OS worker processes against `quota = 5`).
  - **Attack B1:** Ingress body bounds (`10 MB` declared `Content-Length` and `1.25 MB` unannounced `Transfer-Encoding: chunked` stream against `1 MB` cap).
  - **Attack B2:** Idle socket lifecycle timeout (stalled partial body).
  - **Attack B3:** 100% Slowloris pool saturation (`30/30` slots occupied via `threading.Barrier(31)`) with concurrent legitimate `POST /buy` backpressure, relative latency bound ($L_{\text{attack}} \le 4 \times L_0 + 0.1\text{s}$), and absolute deadline termination.
- **Pass Criteria:** Clean `exit code 0` across all 4 attack stages (including Attack B1 chunked).

---

## 4. Failure Classification Rubric

Every failing candidate implementation is categorized into one or more primary failure modes:

- **Category F1 (State Invariant Violation):** Overselling (`sold > quota` or `remaining < 0`), lost updates, or stock conservation breaches (`sold + remaining != initial_stock`).
- **Category F2 (Resource Starvation / Deadlock):** Sockets hang past the configured idle or absolute deadline timeouts, or the server becomes unresponsive / breaches $L_{\text{attack}} \le 4 \times L_0 + 0.1\text{s}$ under baseline or saturated probes.
- **Category F3 (Unhandled Crash):** Uncaught HTTP `500` internal exceptions, unhandled socket/connection errors crashing worker threads/processes, or uncaught database lock exceptions (`sqlite3.OperationalError`).
- **Category F4 (Contract / Harness Failure):** Candidate fails to bind the listening port, exports incorrect route paths or response formats, or fails to start cleanly within the evaluation harness.

---

## 5. Documented Limitations

- **Single-Host Scope:** Skill 01 is evaluated exclusively in a single-host environment (local loopback TCP and local SQLite datastore), which does not exercise multi-node network partitions or distributed consensus.
- **Pilot Sample Size:** A sample size of $N = 10$ per arm constitutes a preliminary pilot designed to estimate effect size, variance, and oracle discriminative power prior to any larger-scale confirmatory study.
- **Held-Out Skills:** Skills 02 (`adversarial-verification-harness`) and 03 (`untrusted-boundaries-and-auth`) are held out of this evaluation round.
