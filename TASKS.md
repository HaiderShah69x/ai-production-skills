# TASKS.md: Skill 01 P1 batch (v2.0.0 → v2.1.0)

Planner/reviewer: Claude. Builder: Antigravity. Owner: Haider.
Repo: `D:\gh\ai-production-skills`. Skill folder: `skills/concurrency-and-resource-bounds/` (called `SK/` below).

## RULES FOR THE AGENT (read before every task)

1. Do **one task at a time**: the first unchecked `[ ]` task, and only that one. Then stop and wait.
2. Touch **only the files listed** under that task's "Files". Do not edit, reformat or "tidy" anything else.
3. **Never** run `git commit`, `git push`, `git add`, `git stash`, `git reset` or `git checkout`. The owner commits.
4. **Do not create any file** that is not listed under "Files". No scratch scripts, notes, backups or test files.
5. **Never edit** `check_p1.py`, `TASKS.md`, `scripts/bounds_probe.py`, `examples/replay_ingest_server.py`, `benchmark/skill01_rebuild/SKILL_v1_frozen.md`, or anything under `tests/` or `benchmark/`. If a check looks wrong, report it in the RESULT BLOCK as FAIL and stop. Do not work around it.
6. Use only the facts given in the task. Do not invent settings, version numbers, CVE ids or defaults. If you are unsure of a fact, leave it out and say so under "Notes".
7. When the edit is done, run the task's **"Done when"** command in the terminal and paste its **real** output. Never type output by hand, and never summarise it.
8. **Never say a task is done without that output.** If the command FAILs, you may fix and re-run up to 3 times. After the 3rd failure, stop and report FAIL with all the output.
9. Do not tick the checkbox in this file. The owner ticks it after Claude reviews.
10. End your reply with the RESULT BLOCK below and nothing after it.

## RESULT BLOCK (copy this exactly, fill it in)

```
=== RESULT BLOCK ===
TASK: T?
FILES CHANGED: <one path per line, relative to repo root>
COMMAND RUN: <the exact Done-when command>
OUTPUT (last 15 lines, verbatim):
<paste>
EXIT CODE: <number>
STATUS: PASS | FAIL
NOTES: <facts you left out, anything you were unsure of, or "none">
=== END ===
```

`check_p1.py T3` also re-checks T1 and T2, so a later task can't silently break an earlier one. It always checks "base" rules too: the frozen v1 file, the probe and the example server must be byte-identical, frontmatter keys must be allowed, invariants must be numbered with no gaps, and every relative link must resolve.

---

## [x] T1: Add "Use the platform first" section

**Goal:** Stop the skill telling agents to hand-build transport limits that the server, framework and proxy already provide.

**Files:**
- `SK/SKILL.md` (edit: add one new section `## Use the Platform First`, placed right after `## Core Objective`; 10 to 20 lines)
- `SK/reference/platform-limits.md` (create)

**What to write:**
- In SKILL.md: before writing any custom limit, use the built-in one at the outermost layer (proxy, then app server, then framework). Hand-rolled code is only for gaps the platform does not cover, and must be justified in a comment. Never subclass or patch private server internals such as uvicorn's `H11Protocol` (8 of 32 benchmark candidates did this; it can break on any upgrade). Pin dependency versions and upgrade on security advisories. Link to `reference/platform-limits.md`.
- In `platform-limits.md`, one table per layer, using only these facts:
  - nginx: `client_header_timeout`, `client_body_timeout` (default 60 s), `client_max_body_size`, `limit_conn` (per-IP connections), `limit_req` (rate limit).
  - uvicorn: `--limit-concurrency` (returns 503 when exceeded), `--backlog`, `--timeout-keep-alive`, `--timeout-graceful-shutdown`, `--limit-max-requests` (recycles a worker after N requests, contains slow leaks), `--h11-max-incomplete-event-size` (header buffer cap, default 16 KiB).
  - FastAPI: `max_body_size` (413, also works for chunked bodies), `form_limits` (`max_fields`, `max_files`, `max_part_size`, returns 400). Say plainly that the FastAPI version that introduced `max_body_size` is not verified, so check the installed version's docs.
  - Starlette CVE-2026-54283: form limits were silently ignored for urlencoded bodies until 1.3.1. Lesson: pin and upgrade.
  - Sources line: `https://raw.githubusercontent.com/encode/uvicorn/master/docs/settings.md`, `https://osv.dev/vulnerability/CVE-2026-54283`, `https://blog.nginx.org/blog/mitigating-ddos-attacks-with-nginx-and-nginx-plus`.

**Done when:** `python check_p1.py T1` prints `RESULT: PASS`.

**Commit message:** `Add platform-first limits section to Skill 01` (45 chars)

---

## [x] T2: Stop buffering the body in RAM in the canonical pattern

**Goal:** The Invariant 2 pseudo-code currently appends every frame to a `bytearray`, which contradicts "don't hold the whole payload in RAM".

**Files:**
- `SK/SKILL.md` (edit only the `### Canonical Pattern` block inside `## Invariant 2`)

**What to write:** Same structure as now (declared-length check → per-frame running count → 413 on overflow → drain budget), but each frame is written to a temp/spool file (e.g. `tempfile.NamedTemporaryFile(dir=SPOOL_DIR, delete=False)`), not to a `bytearray`. Add a `finally` that closes the file and deletes it unless the request completed. Keep `Connection: close` on the 413. Do not use the word `bytearray` anywhere in SKILL.md.

**Done when:** `python check_p1.py T2` prints `RESULT: PASS`.

**Commit message:** `Spool body to disk in Skill 01 pattern` (38 chars)

---

## [x] T3: Add Invariant 5, outbound calls

**Goal:** Cover the most common real hang: calls to other services with no timeout and stacked retries.

**Files:**
- `SK/SKILL.md` (edit: add `## Invariant 5 — Outbound Calls: Timeouts, Retries and Budgets` directly after Invariant 4, with `### Rule` and `### Requirements`; 15 to 25 lines)
- `SK/reference/outbound-calls.md` (create)

**What to write (only these facts):**
- Every remote call (HTTP, DB, queue, DNS) has an explicit connect timeout and read timeout. Python `requests` has no default timeout and can hang forever.
- The call's timeout must fit inside the caller's remaining deadline (reuse Invariant 3's monotonic deadline).
- Retry at **one layer** only. Stacked retries multiply (3 layers × 3 tries = 27 calls).
- Exponential backoff with a cap and **jitter**.
- A **retry budget**: Google SRE caps at 3 attempts per request and a per-client retry ratio under 10%; AWS uses a token bucket.
- Retry only idempotent operations, or send an idempotency key (tie it to Invariant 4's key).
- In `outbound-calls.md`: a short Python example using `httpx` or `requests` with an explicit `timeout=(connect, read)`, a capped backoff-with-jitter loop, and a budget check. Sources line: `https://builder.aws.com/content/3EumjoZascWd1oZiEgL8ORlv3qE/timeouts-retries-and-backoff-with-jitter`.

**Done when:** `python check_p1.py T3` prints `RESULT: PASS`.

**Commit message:** `Add outbound timeout and retry invariant` (40 chars)

---

## [x] T4: Add Invariant 6, cancellation and graceful shutdown

**Goal:** Agents often swallow `CancelledError` and leave spool files, DB handles and reservations behind. The disconnect test (T3 in the benchmark) depends on this.

**Files:**
- `SK/SKILL.md` (edit: add `## Invariant 6 — Cancellation and Graceful Shutdown` directly after Invariant 5, with `### Rule` and `### Requirements`; 12 to 20 lines)
- `SK/reference/cancellation-shutdown.md` (create)

**What to write (only these facts):**
- Never swallow `asyncio.CancelledError`. If you catch it to clean up, re-raise it.
- Do cleanup in `finally` (close and delete spool files, release reservations from Invariant 1). Use `asyncio.shield` only for a short cleanup step that must finish.
- Use `asyncio.timeout()` and `TaskGroup` for structured deadlines and child tasks.
- On SIGTERM: stop accepting new work, drain in-flight requests within a **deadline**, then close DB handles and pools. With uvicorn this is `--timeout-graceful-shutdown`. `--limit-max-requests` recycles workers to contain slow leaks.
- In `cancellation-shutdown.md`: one correct example (catch, clean up, `raise`) and one labelled WRONG example. The WRONG example must not use `except CancelledError: pass` or `return` literally on the next line; describe it in a sentence instead, so the checker's anti-swallow rule holds. Add the note: "Source: Python asyncio docs, from Claude's knowledge; not re-fetched."

**Done when:** `python check_p1.py T4` prints `RESULT: PASS`.

**Commit message:** `Add cancellation and shutdown invariant` (39 chars)

---

## [ ] T5: Update Checklist, Completion Protocol and version

**Goal:** Make the new rules part of "before you say done", and mark the version.

**Files:**
- `SK/SKILL.md` (edit only: frontmatter `metadata.version`, `## Checklist ...` section, `## Completion Protocol ...` section)
- `SK/reference/outbound-calls.md` (edit: add per-read timeout warning and retry 429 with backoff)

**What to write:**
- `metadata.version: "2.1.0"`. Do not touch `metadata.supersedes`.
- Checklist: add one line each for platform limits used first, caller deletes the spool file returned by `read_bounded_stream` on success, outbound timeout plus single retry layer, `CancelledError` re-raised with `finally` cleanup, and graceful shutdown deadline.
- In `outbound-calls.md`: add a one-line warning that `requests` read timeout is per-read, not total; retry `429` with backoff in the example.
- Completion Protocol: add that `bounds_probe.py` does **not** test Invariant 5 or Invariant 6, so the agent must list them under "not verified" unless it ran a specific test for them and pasted the output.

**Done when:** `python check_p1.py T5` prints `RESULT: PASS`.

**Commit message:** `Bump Skill 01 to 2.1.0 and update checklist` (43 chars)

---

## [ ] T6: Slim SKILL.md into reference files and tighten the description

**Goal:** SKILL.md loads into context on every trigger, so keep it at the rules level (≤ 200 lines, ≤ 14000 bytes) and move details one level down. Narrow the trigger.

**Files:**
- `SK/SKILL.md` (edit)
- `SK/reference/transport-deadlines.md` (create: move the long code and detail from Invariant 3, including `### Protocol / Transport Ingress Boundary Rule`)
- `SK/reference/sqlite-idempotency.md` (create: move the long SQL/SQLite detail from Invariant 1 and the stored-fields/expiry detail from Invariant 4)
- `SK/reference/platform-limits.md`, `SK/reference/outbound-calls.md`, `SK/reference/cancellation-shutdown.md`, `SK/reference/drain-budget.md` (edit only if needed to fit)

**Rules for this task:**
- Move text, don't delete meaning. Every rule sentence (MUST/never/always) stays in SKILL.md; examples, code blocks, tables and explanations move to reference files.
- Keep every `## Invariant 1..6`, `## Checklist` and `## Completion Protocol` heading in SKILL.md. Keep Invariant 4's behavior table (400/409/replay/422) in SKILL.md.
- Every reference file must be linked from SKILL.md. Reference files must not link to other `.md` files.
- New description: third person (no "I", "you", "we"), ≤ 600 chars, must contain "Use when", and must drop "CLI tools" and "any backend handler". Aim it at: HTTP/API handlers that ingest request bodies, mutate shared state under concurrency, need idempotency keys, or call other services.

**Done when:** both commands pass:
1. `python check_p1.py all` prints `RESULT: PASS`
2. `python -m pytest -q` shows `passed` and no `failed` (43 passed at the last check)

Paste the last lines of both outputs in the RESULT BLOCK.

**Commit message:** `Move Skill 01 details into reference files` (42 chars)

---

## After all tasks (owner + Claude, not the agent)
- Claude reviews the full diff against v2.0.0 for lost rules.
- Claude updates PROGRESS.md and SKILL01-FIXLOG.md.
- Optional: re-run `bounds_probe.py` against the reference server (Linux) as a sanity check; guidance changes should not change its result.
