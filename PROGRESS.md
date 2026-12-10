# PROGRESS.md — ai-production-skills

Last updated: 2026-12-09 (Claude, against GitHub commit `32b7c45` "Create test_asgi_stream.py" plus the Skill 01 v2 changes; details of the v2 work in SKILL01-FIXLOG.md in the project files).

Legend: **[verified]** = Claude ran it on 2026-12-09 and saw the output. **[from docs]** = stated in README/RESULTS, not re-run. **[inferred]** = Claude's reading of the code/commits, may be wrong.

GitHub now matches the local layout: Skill 01 lives at `benchmark/skill01_rebuild/`, and `benchmark/harness_task/` and `benchmark/METHODOLOGICAL_AUDIT.md` are committed. The README links to those paths now resolve. [verified]

## Done

### Skill 01: concurrency-and-resource-bounds
- v1 skill written and frozen 2026-11-29. [from docs]
- Older pilot (`benchmark/RESULTS.md`, `attacks/blackbox_oracle.py`): 13 candidates, Control 0/5, Plain spec 3/3, Treatment 4/5. [from docs]
- Transfer task (`benchmark/transfer_task/`, 12 candidates, 4 arms): Control 0/3, Placebo 0/3, One-line 2/3, Treatment 3/3. [from docs]
- Skill 01 rebuild (`benchmark/skill01_rebuild/`): contract, physical oracle, reference and broken servers, 5 single-fault controls, 32 candidates, 16 underspecified candidates. [verified that files exist]
- Oracle patched to remove the `write_eof()` teardown race and add a 25 ms retry for loopback resets; disclosed in RESULTS "Evaluation Lineage". [from docs]
- 5x stability sweep: 158/160 (98.8%). [from docs; sweep not re-run]
- Underspecified prompt experiment: rigid 5.5 s T5 0/24 both arms, behavioral T5 7/8 vs 8/8. [from docs]
- Conclusion: no measurable benefit from the skill on this task. [from docs]
- `physical_oracle.py`: reference server 5/5 exit 0, broken server 5/5 failed exit 1 (new paths). [verified]

### Skill 01 v2 (P0 batch, ported to the new layout, ready to commit)
- v1 kept byte-for-byte at `benchmark/skill01_rebuild/SKILL_v1_frozen.md` (`cmp` against the v1 `SKILL.md` on main: identical). Live skill is v2.0.0. [verified]
- Fixed: idempotency semantics (replay original / 409 in flight / 422 mismatch), `BEGIN IMMEDIATE`, reserve, work, commit/release, missing Invariant 4, frozen header. Added a Completion Protocol. [verified in file]
- Added `scripts/bounds_probe.py`, `examples/replay_ingest_server.py`, `reference/drain-budget.md`. All `skill01_rebuild/` paths inside them now say `benchmark/skill01_rebuild/`. [verified]
- Probe sha256 is now `19046bc5…` (was `3af4c321…`; only the docstring path changed). [verified]
- Probe results after the port, 1 run each, Linux, Python 3.13: reference 9/9 exit 0; replay example 9/9 exit 0; broken server 6 failed exit 1; fault_01..05 each fail exactly their one target check. [verified]

### Skill 02: adversarial-verification-harness
- `run_skill02_benchmark.py`: mutation score 100.0% (108/108), exit 0. This now matches the README's 108 mutants (the earlier 123-mutant runner was replaced in the sync). [verified]
- `benchmark/harness_task/` (12 candidates + RESULTS.md) is committed. [verified that files exist]

### Skill 03: untrusted-boundaries-and-auth
- `run_skill03_benchmark.py`: vulnerable 8 failed / 9 passed, hardened 17/17, exit 0. [verified]

### Tests
- `python -m pytest -q`: 43 passed in 0.67 s (includes root `test_asgi_stream.py`). [verified]

## In progress / half-finished

- **Publishing the suite and findings.** Stated next step in about-me.md. [inferred]
- **Skill 03** has fixtures and a runner but no LLM-candidate experiment. [inferred]

## Left to do

1. Commit Skill 01 v2 (this batch), then work through P1 in SKILL01-RESEARCH.md section 6 (platform limits first, outbound timeouts/retries, cancellation + shutdown, reference files).
2. Remove the 3 committed `.pyc` files (`fixtures/__pycache__/*.pyc`, `tests/__pycache__/*.pyc`); `.gitignore` already ignores new ones. Add `spool/` to `.gitignore`.
3. Root `CONTRACT.md` links to `file:///d:/ai-production-skills/...` (Windows local path). Make it a relative link.
4. README "Reproduction Commands" for Skill 01 still point at the old inline harness, not the physical oracle / stability sweep that produced 158/160. Add the real commands.
5. Add a pinned `requirements.txt`. Decide whether `fixtures/*.db` should stay tracked (they are tracked but `*.db` is now ignored).
6. Decide whether `test_asgi_stream.py` belongs in `tests/` instead of the repo root.
7. Re-run `run_stability_matrix.py` on the current oracle to confirm 158/160 still holds, and save the raw log. [not run: slow]
8. Optional: Skill 03 LLM-candidate experiment; a harder task or weaker model to test "skills help when requirements are missing".

## Known bugs / inconsistencies

- `EXPERIMENT.md` pre-registers a 10 vs 10 two-arm pilot; the pilot that was run has 13 candidates in 3 arms (5/3/5). Needs a deviation note. [verified earlier]
- `physical_oracle.py` header says "FROZEN … Do not modify", but it was patched after freezing (disclosed in RESULTS). [verified earlier]
- Oracle uses fixed port 8000, so two runs at once or a lingering socket will collide. [verified in code]
- Skill 03: README invariant says the vulnerable target must fail at least 80% of security tests; the run shows 8/17 (47%). May be fine if the 9 passing tests are positive-parity tests, but it isn't documented. [numbers verified; interpretation inferred]
- `bounds_probe.py`: Linux only so far (Windows untested); no HTTPS; `same_key_different_body` is nondeterministic against per-process dedup (fault_04). Negative controls run once each, not 5x. [verified]
- All candidates come from one model (Claude 3.5 Sonnet via Antigravity); results don't generalize. Already disclosed. [from docs]
- about-me.md lists the repo as `haider-ops-dev/ai-production-skills`; the actual repo is `HaiderShah69x/ai-production-skills`. [verified]
