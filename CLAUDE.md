# CLAUDE.md — ai-production-skills

Read this file and `PROGRESS.md` at the start of every session. Update `PROGRESS.md` at the end of every piece of work.

## What this project is

An adversarial benchmark suite that tests whether "agent skills" (the `skills/*/SKILL.md` files) make AI coding agents write production-safe code. Each skill is paired with:

- a vulnerable fixture and a hardened fixture,
- an adversarial runner (oracle) that must fail the vulnerable one and pass the hardened one,
- for Skill 01, multi-arm experiments (control / placebo / one-line / treatment) on LLM-generated candidate servers.

Purpose: personal research and public portfolio. Owner: Haider (BS Cyber Security, Air University Kamra).

The headline finding so far is a **null result**: on the Skill 01 task, the skill gave no measurable benefit over a full contract or an underspecified prompt (all arms near ceiling). Do not "improve" this conclusion. Report results as they are.

## Stack

- Python (local machine runs 3.14 per committed `.pyc` files; also verified on 3.13 Linux). Windows was the original dev OS; code also runs on Linux.
- stdlib `asyncio`, `socket`, `sqlite3` (WAL mode), `multiprocessing`/`subprocess`
- `uvicorn`, `starlette`, `fastapi`, `h11`, `psutil`, `pytest`
- There is **no `requirements.txt`** yet. Install: `pip install fastapi uvicorn starlette h11 psutil pytest`

## Layout

```
skills/                              the 3 SKILL.md files under test
  concurrency-and-resource-bounds/   Skill 01 (v2.0.0; v1 frozen copy in benchmark/skill01_rebuild/)
    scripts/bounds_probe.py          9-check black-box probe (do not edit to make a target pass)
    examples/replay_ingest_server.py replay-policy example server (passes probe 9/9)
    reference/drain-budget.md
  adversarial-verification-harness/  Skill 02
  untrusted-boundaries-and-auth/     Skill 03
benchmark/
  skill01_rebuild/                   Skill 01 reconstruction (frozen 2026-11-30)
    CONTRACT.md                      streaming-ingest contract given to candidates
    SKILL_v1_frozen.md               byte-identical copy of Skill 01 v1
    physical_oracle.py               5-test oracle (RSS, 413, disconnect cleanup, WAL race, timeout)
    reference_server.py              positive control (must pass 5/5)
    broken_server.py                 negative control (must fail)
    single_faults/fault_0[1-5]*      each fails exactly one oracle test
    pilot_runs/<arm>/run_0[1-8].py   32 LLM candidates (Claude 3.5 Sonnet via Antigravity)
    underspecified_runs/<arm>/       16 underspecified-prompt candidates
    prompts/PROMPT_UNDERSPECIFIED.md
    run_stability_matrix.py          32 x 5 sweep -> stability_results.json
    underspecified_results.json
    RESULTS.md
  harness_task/                      Skill 02 agent benchmark (CONTRACT, RESULTS, 12 candidates)
  transfer_task/                     transfer task (12 candidates)
  pilot_runs/, RESULTS.md            older 13-candidate pilot (attacks/blackbox_oracle.py)
  METHODOLOGICAL_AUDIT.md
attacks/                             older Skill 01 harness + Skill 02/03 runners + transfer oracle
fixtures/                            vulnerable/hardened apps, banking/auth fixtures, AST mutator, test DBs
tests/                               pytest suites for Skills 02/03
test_asgi_stream.py                  root-level pytest file (collected by `pytest`)
CONTRACT.md, EXPERIMENT.md           older pilot contract and pre-registration
```

## How to run (all verified 2026-12-09 on Linux, Python 3.13, commit 32b7c45 + Skill 01 v2)

```bash
python -m pytest -q                                          # 43 passed
python attacks/run_skill02_benchmark.py                      # mutation score 100.0% (108/108), exit 0
python attacks/run_skill03_benchmark.py                      # vulnerable 8 failed/9 passed, hardened 17/17, exit 0
python benchmark/skill01_rebuild/physical_oracle.py benchmark/skill01_rebuild/reference_server.py   # 5/5, exit 0
python benchmark/skill01_rebuild/physical_oracle.py benchmark/skill01_rebuild/broken_server.py      # 5/5 failed, exit 1
python skills/concurrency-and-resource-bounds/scripts/bounds_probe.py \
  --launch "python -m uvicorn reference_server:app --workers 2 --port {port}" \
  --cwd <copy-of-server-dir> --spool-dir <dir>/spool --db <dir>/dedup.db --duplicate-policy conflict   # 9/9, exit 0
python attacks/run_attacks_inline.py --target fixtures/vulnerable_app.py         # exit 0 (vuln confirmed)
python attacks/run_attacks_inline.py --target fixtures/hardened_app.py           # exit 0
python benchmark/skill01_rebuild/run_stability_matrix.py    # 160 runs, slow (not re-run yet)
```

Run `bounds_probe.py` against a copy of the server in a temp folder so spool files and `dedup.db` don't land in the repo.

Side effects of running: the oracle binds fixed port 8000; the inline runner modifies `fixtures/store_*.db` and creates `fixtures/.ipc_slots/`; every run writes `__pycache__/`. `.gitignore` covers `*.db`, `__pycache__/`, `*.pyc` and `.ipc_slots*/` but not `spool/`, so check the GitHub Desktop changes list before committing.

## Research rules (from the owner)

- Keep **oracle/instrumentation bugs strictly separate from candidate faults.** If a failure might be the harness (socket teardown, port reuse, retry timing, Windows loopback resets), prove which one it is before counting it.
- Frozen files (`CONTRACT.md` with a FROZEN header, `SKILL.md` with `frozen:`, `physical_oracle.py`) are not edited silently. Any change gets a written disclosure in RESULTS (see the existing "Evaluation Lineage" section) and raw scores are never rewritten.
- Avoid rigid timeouts that hide behavior; report rigid and behavioral scores side by side.
- Always check socket lifecycle (`write_eof()`, `close()`), retry backoff, RSS growth, orphan files, open handles.
- `N` = unique candidates. Repeats measure stability, not sample size. Never present repeats as independent samples.
- Every claim in README/RESULTS must point to a file in the repo that reproduces it.

## Working rules for Claude (strict)

1. **No happy-path-only code.** Every change handles errors, timeouts, disconnects, empty/oversized input, concurrency and cleanup. State which edge cases you handled and which you did not.
2. **No hallucinated APIs, files, flags or results.** Before using a function, file, CLI flag or library API, confirm it exists (read the file, `grep`, `--help`, or the installed package). If a doc mentions a file, check it exists before relying on it (see PROGRESS.md for known gaps).
3. **Never declare something done without running it.** "Done" means: the command was run, and the real output (or the relevant tail) is pasted in the reply, including the exit code. If you could not run it, say "not run" and why.
4. **Report everything that went wrong.** Every failure, skipped step, flaky result, warning, timeout and assumption gets listed. Do not summarize a partial pass as a pass.
5. **Say when unsure.** Use "I don't know" or "I think, not verified" rather than guessing. Mark inferences as inferred.
6. **Never weaken a test to make it pass.** No skipping, loosening thresholds, adding retries that hide candidate faults, or mocking the thing under test, unless the owner explicitly approves and it is disclosed in RESULTS.
7. **Don't change numbers in RESULTS/README by hand.** Numbers come from a script run whose raw output is committed (JSON or log).
8. **Hardware limits:** the owner's laptop is an i5 8th gen, 16 GB RAM, RX 550 2 GB, no CUDA. Don't propose GPU-heavy, multi-GB-memory or cloud-only workflows. Keep concurrency tests sized to run locally.
9. Small, reviewable diffs. Update `PROGRESS.md` at the end of each task (what changed, what was run, what's still open).

## Conventions

- Git commit messages: imperative, under 50 characters, no `feat:`/`fix:`/`chore:` prefixes. (Older commits used `feat(skill-03):`; don't continue that.)
- Every delivered change comes with its exact commit message (50 characters or fewer).
- The owner commits with GitHub Desktop (no command line). Deliver changes as a zip laid out in repo paths, plus GitHub Desktop steps split into small logical commits. Don't hand over `git am` patches.
- The owner's working copy is `D:\gh\ai-production-skills` (a GitHub Desktop clone, matches GitHub as of commit 32b7c45). `D:\ai-production-skills` is the older backup.
- Communication: direct, concise, peer-level. No filler. Explain with concrete examples first.
- Don't commit `__pycache__/`, `*.pyc`, modified `fixtures/*.db`, `fixtures/.ipc_slots/`, `spool/`, or `dedup.db`.
