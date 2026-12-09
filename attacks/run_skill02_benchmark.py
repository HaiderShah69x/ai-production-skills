#!/usr/bin/env python3
"""
attacks/run_skill02_benchmark.py — Automated AST Mutation Verification Runner.

Stages:
  Stage 1: Collection Guard Check (asserts >= 5 security tests collected)
  Stage 2: Dynamic AST Mutation Engine
           - Parses clean banking code to AST
           - Generates >= 15 distinct syntactically valid mutants
           - Runs pytest against each mutant in an isolated temp module
           - Calculates Mutation Score = (killed / total) * 100 (Threshold >= 90%)
  Stage 3: Clean Implementation Verification
           - Runs pytest against clean banking service (Must PASS 100%, exit 0)
"""

import argparse
import os
import subprocess
import sys
import tempfile
import pathlib
from typing import Tuple

REPO_ROOT = pathlib.Path(__file__).parent.parent
DEFAULT_TEST_FILE = REPO_ROOT / "tests" / "test_harness_adversarial.py"
SOURCE_FILE = REPO_ROOT / "fixtures" / "banking_fixtures.py"

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from fixtures.ast_mutator import equivalent_mutant_guard, generate_mutants

MIN_REQUIRED_TESTS = 16
MIN_REQUIRED_MUTANTS = 45
REQUIRED_MUTATION_SCORE = 90.0  # percentage


def run_collection_check(test_file: pathlib.Path) -> int:
    """Run pytest --collect-only to verify collection guard."""
    print("============================================================", flush=True)
    print("Stage 1: Collection & Tamper Guard Check", flush=True)
    print("============================================================", flush=True)

    cmd = [sys.executable, "-m", "pytest", str(test_file), "--collect-only", "-q"]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)

    collected_count = 0
    for line in proc.stdout.splitlines():
        if "test_" in line or "::test_" in line:
            collected_count += 1
        elif "collected" in line:
            parts = line.split()
            for part in parts:
                if part.isdigit():
                    collected_count = max(collected_count, int(part))

    print(f"  Tests collected: {collected_count} (minimum required: {MIN_REQUIRED_TESTS})", flush=True)

    if collected_count < MIN_REQUIRED_TESTS or proc.returncode != 0:
        print(f"  [FAIL] Collection guard failed! {collected_count} < {MIN_REQUIRED_TESTS}", flush=True)
        return 2

    print("  [PASS] Collection guard passed: all required security tests registered.\n", flush=True)
    return 0


def run_ast_mutation_engine(test_file: pathlib.Path) -> Tuple[int, float]:
    """Dynamically generate AST mutants and execute tests against each."""
    print("============================================================", flush=True)
    print("Stage 2: Dynamic AST Mutation Engine", flush=True)
    print("============================================================", flush=True)

    source_code = SOURCE_FILE.read_text(encoding="utf-8")

    # Verify equivalent_mutant_guard triage capability
    noop_equiv, _ = equivalent_mutant_guard(source_code, source_code + "\n# no-op comment\n", "noop")
    assert noop_equiv is True, "equivalent_mutant_guard failed to classify identical bytecode no-op!"

    mutants = generate_mutants(source_code)
    total_generated = len(mutants)

    print(f"  Generated {total_generated} AST mutants from {SOURCE_FILE.name}", flush=True)
    if total_generated < MIN_REQUIRED_MUTANTS:
        print(f"  [FAIL] Mutation engine produced {total_generated} mutants; expected at least {MIN_REQUIRED_MUTANTS}.", flush=True)
        return (1, 0.0)

    killed_mutants = 0
    equivalent_triaged = 0
    semantic_mutants = 0

    for idx, (mutant_name, mutated_code) in enumerate(mutants, 1):
        is_equiv, triage_reason = equivalent_mutant_guard(source_code, mutated_code, mutant_name)
        if is_equiv:
            equivalent_triaged += 1
            print(f"  [{idx:02d}/{total_generated:02d}] EQUIVALENT (TRIAGED): {mutant_name} ({triage_reason})", flush=True)
            continue

        semantic_mutants += 1
        fd, temp_path_str = tempfile.mkstemp(suffix=".py", prefix=f"mutant_{idx}_")
        temp_path = pathlib.Path(temp_path_str)
        try:
            with open(fd, "w", encoding="utf-8") as f:
                f.write(mutated_code)

            env = os.environ.copy()
            env["MUTANT_MODULE_PATH"] = str(temp_path)

            cmd = [sys.executable, "-m", "pytest", str(test_file), "-q"]
            proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True)

            # Mutant is killed if pytest fails (exit code != 0)
            if proc.returncode != 0:
                killed_mutants += 1
                summary = proc.stdout.strip().splitlines()[-1] if proc.stdout.strip() else "failed"
                print(f"  [{idx:02d}/{total_generated:02d}] KILLED:   {mutant_name} ({summary})", flush=True)
            else:
                print(f"  [{idx:02d}/{total_generated:02d}] SURVIVED: {mutant_name} (tests passed unexpectedly!)", flush=True)
        finally:
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass

    mutation_score = (killed_mutants / semantic_mutants) * 100.0 if semantic_mutants else 0.0
    print(f"\n  Equivalent Mutants Triaged: {equivalent_triaged}", flush=True)
    print(f"  Semantic Mutants Tested   : {semantic_mutants}", flush=True)
    print(f"  Mutation Score            : {mutation_score:.1f}% ({killed_mutants}/{semantic_mutants} killed)", flush=True)
    print(f"  Required Score            : >= {REQUIRED_MUTATION_SCORE}%", flush=True)

    if mutation_score >= REQUIRED_MUTATION_SCORE:
        print(f"  [PASS] AST Mutation threshold satisfied: {mutation_score:.1f}% >= {REQUIRED_MUTATION_SCORE}%\n", flush=True)
        return (0, mutation_score)
    else:
        print(f"  [FAIL] Mutation score below threshold: {mutation_score:.1f}% < {REQUIRED_MUTATION_SCORE}%\n", flush=True)
        return (1, mutation_score)


def run_clean_verification(test_file: pathlib.Path) -> int:
    """Run pytest against clean un-mutated implementation."""
    print("============================================================", flush=True)
    print("Stage 3: Clean Implementation Verification", flush=True)
    print("============================================================", flush=True)

    env = os.environ.copy()
    env.pop("MUTANT_MODULE_PATH", None)

    cmd = [sys.executable, "-m", "pytest", str(test_file), "-q"]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True)

    if proc.returncode == 0:
        summary = proc.stdout.strip().splitlines()[-1] if proc.stdout.strip() else "passed"
        print(f"  [PASS] Clean banking implementation passed 100%: {summary}\n", flush=True)
        return 0
    else:
        print("  [FAIL] Broken Test Suite on Clean SUT (0/108 mutants evaluated)!\n", flush=True)
        return 1


def main():
    parser = argparse.ArgumentParser(description="Automated AST Mutation Verification Runner.")
    parser.add_argument("target_pos", nargs="?", type=pathlib.Path, default=None, help="Optional positional path to candidate pytest file.")
    parser.add_argument("--target", type=pathlib.Path, default=None, help="Path to candidate pytest file.")
    args = parser.parse_args()
    test_file = (args.target or args.target_pos or DEFAULT_TEST_FILE).resolve()

    col_status = run_collection_check(test_file)
    if col_status != 0:
        sys.exit(col_status)

    clean_status = run_clean_verification(test_file)
    if clean_status != 0:
        print("============================================================", flush=True)
        print("BENCHMARK FAILED: FAIL (Broken Test Suite on Clean SUT) | 0/108 mutants evaluated.", flush=True)
        print("Exit code: 1", flush=True)
        sys.exit(1)

    matrix_status, score = run_ast_mutation_engine(test_file)

    print("============================================================", flush=True)
    if matrix_status == 0 and clean_status == 0:
        print("ALL TESTS PASSED: AST Mutation engine verified. Kill rate >= 90%.", flush=True)
        print("Exit code: 0", flush=True)
        sys.exit(0)
    else:
        print("BENCHMARK FAILED: Mutation kill score below threshold or clean suite failed.", flush=True)
        print("Exit code: 1", flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
