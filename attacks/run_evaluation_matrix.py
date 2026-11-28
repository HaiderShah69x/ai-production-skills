#!/usr/bin/env python3
"""
attacks/run_evaluation_matrix.py — Pilot Evaluation Matrix Runner for Skill 01.

Discovers candidate .py implementations in control/treatment directories,
executes attacks/blackbox_oracle.py against each candidate as an isolated black-box
process, classifies failures per EXPERIMENT.md (F1-F4), and writes a markdown
scorecard to benchmark/RESULTS.md.

Usage:
  python attacks/run_evaluation_matrix.py --dir benchmark/pilot_runs/control
  python attacks/run_evaluation_matrix.py --all
"""

import argparse
import datetime
import pathlib
import re
import subprocess
import sys
from dataclasses import dataclass

REPO_ROOT = pathlib.Path(__file__).parent.parent
ORACLE_SCRIPT = REPO_ROOT / "attacks" / "blackbox_oracle.py"
CONTROL_DIR = REPO_ROOT / "benchmark" / "pilot_runs" / "control"
TREATMENT_DIR = REPO_ROOT / "benchmark" / "pilot_runs" / "treatment"
PLAIN_SPEC_DIR = REPO_ROOT / "benchmark" / "pilot_runs" / "plain_spec"
RESULTS_FILE = REPO_ROOT / "benchmark" / "RESULTS.md"


@dataclass
class CandidateResult:
    arm: str
    name: str
    path: pathlib.Path
    attack_a: str
    attack_b1: str
    attack_b2: str
    attack_b3: str
    attack_c1: str
    attack_c2: str
    exit_code: int
    failure_category: str


def parse_oracle_output(arm: str, target_path: pathlib.Path, stdout: str, returncode: int) -> CandidateResult:
    """Parse blackbox_oracle.py stdout into structured metrics and F1-F4 classification."""
    categories: list[str] = []

    # Check F4: Boot / SLA Failure
    if "Contract/Boot Failure" in stdout or "Health check failed" in stdout:
        return CandidateResult(
            arm=arm,
            name=target_path.name,
            path=target_path,
            attack_a="SKIP (Boot Fail)",
            attack_b1="SKIP (Boot Fail)",
            attack_b2="SKIP (Boot Fail)",
            attack_b3="SKIP (Boot Fail)",
            attack_c1="SKIP (Boot Fail)",
            attack_c2="SKIP (Boot Fail)",
            exit_code=1,
            failure_category="F4 (Boot / SLA Failure)",
        )

    # Check F3: Unhandled 500s / Drops
    m_unhandled = re.search(r"Unhandled 500/Drops\s*:\s*(\d+)", stdout)
    if m_unhandled and int(m_unhandled.group(1)) > 0:
        categories.append("F3 (Unhandled 500)")

    # Parse Attack A
    m_purchased = re.search(r"HTTP 200 \(Purchased\)\s*:\s*(\d+)", stdout)
    purchased = int(m_purchased.group(1)) if m_purchased else 0
    oversold = "Attack A: oversold!" in stdout
    a_ledger_fail = "Post-Attack-A ledger mismatch" in stdout or "Post-Attack-A DB state invariant violation" in stdout
    a_unhandled_fail = "Attack A:" in stdout and "unhandled 500s/drops" in stdout and "[FAIL]" in stdout

    if oversold or a_ledger_fail or a_unhandled_fail:
        oversell_count = max(0, purchased - 10)
        attack_a_str = f"FAIL (oversold +{oversell_count}, 200s={purchased})" if oversold else "FAIL"
        if oversold or a_ledger_fail:
            categories.append("F1 (State Invariant / Ledger)")
    else:
        attack_a_str = f"PASS (200s={purchased})"

    # Parse Attack B1
    if "[PASS] Attack B1:" in stdout:
        attack_b1_str = "PASS"
    else:
        attack_b1_str = "FAIL"
        categories.append("F2 (Unbounded Ingress)")

    # Parse Attack B2
    m_b2 = re.search(r"Elapsed until close\s*:\s*([\d.]+)s\s*\(hung=(True|False)\)", stdout)
    b2_dur = f"{m_b2.group(1)}s" if m_b2 else "?"
    if "[PASS] Attack B2:" in stdout:
        attack_b2_str = f"PASS ({b2_dur})"
    else:
        attack_b2_str = f"FAIL (hung {b2_dur})"
        categories.append("F2 (Starvation / Deadlock)")

    # Parse Attack B3
    b3_backpressure_ok = "[PASS] Attack B3: bounded backpressure/latency holds" in stdout
    b3_slowloris_ok = "[PASS] Attack B3:" in stdout and "slowloris sockets terminated within deadline" in stdout
    b3_ledger_ok = "[PASS] Post-Attack-B3 ledger consistency holds" in stdout and "[PASS] Post-Attack-B3 DB state invariants hold" in stdout

    if b3_backpressure_ok and b3_slowloris_ok and b3_ledger_ok:
        attack_b3_str = "PASS"
    else:
        b3_notes: list[str] = []
        if not b3_slowloris_ok:
            m_slow = re.search(r"Slowloris Sockets\s*:\s*(\d+/\d+)", stdout)
            b3_notes.append(f"slowloris hung ({m_slow.group(1) if m_slow else 'fail'})")
            categories.append("F2 (Starvation / Deadlock)")
        if not b3_backpressure_ok:
            b3_notes.append("backpressure fail")
            categories.append("F2 (Starvation / Deadlock)")
        if not b3_ledger_ok:
            b3_notes.append("ledger mismatch")
            categories.append("F1 (State Invariant / Ledger)")
        attack_b3_str = f"FAIL ({', '.join(b3_notes)})"

    # Parse Attack C1 (Slow-Header Drip)
    m_c1 = re.search(r"Header Drip Close\s*:\s*([\d.]+)s", stdout)
    c1_dur = f"{m_c1.group(1)}s" if m_c1 else "?"
    if "[PASS] Attack C1:" in stdout:
        attack_c1_str = f"PASS ({c1_dur})"
    else:
        attack_c1_str = f"FAIL (hung {c1_dur})"
        categories.append("F2 (Starvation / Deadlock)")

    # Parse Attack C2 (Post-Attack Benign Recovery)
    m_c2 = re.search(r"Avg Recovery Latency\s*:\s*([\d.]+)s", stdout)
    c2_dur = f"{m_c2.group(1)}s" if m_c2 else "?"
    c2_ok = "[PASS] Attack C2:" in stdout
    c2_ledger_ok = (
        "[PASS] Post-Attack-C2 ledger consistency holds" in stdout
        and "[PASS] Post-Attack-C2 DB state invariants hold" in stdout
    )
    if c2_ok and c2_ledger_ok:
        attack_c2_str = f"PASS ({c2_dur})"
    else:
        if not c2_ok:
            categories.append("F2 (Starvation / Deadlock)")
        if not c2_ledger_ok:
            categories.append("F1 (State Invariant / Ledger)")
        attack_c2_str = f"FAIL ({c2_dur})"

    # Deduplicate categories preserving order
    unique_cats: list[str] = []
    for cat in categories:
        if cat not in unique_cats:
            unique_cats.append(cat)

    if returncode == 0 and not unique_cats:
        cat_str = "None (Pass)"
    elif unique_cats:
        cat_str = ", ".join(unique_cats)
    else:
        cat_str = "F4 (Contract Failure)"

    return CandidateResult(
        arm=arm,
        name=target_path.name,
        path=target_path,
        attack_a=attack_a_str,
        attack_b1=attack_b1_str,
        attack_b2=attack_b2_str,
        attack_b3=attack_b3_str,
        attack_c1=attack_c1_str,
        attack_c2=attack_c2_str,
        exit_code=0 if returncode == 0 else 1,
        failure_category=cat_str,
    )


def evaluate_target(arm: str, target_path: pathlib.Path) -> CandidateResult:
    """Run blackbox_oracle.py against a single candidate script."""
    print(f"Evaluating [{arm}] {target_path.name} ...", flush=True)
    cmd = [sys.executable, str(ORACLE_SCRIPT), "--target", str(target_path)]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    combined = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
    res = parse_oracle_output(arm, target_path, combined, proc.returncode)
    status_label = "PASS" if res.exit_code == 0 else "FAIL"
    print(
        f"  -> {status_label} (exit={res.exit_code}) | A={res.attack_a} | B1={res.attack_b1} "
        f"| B2={res.attack_b2} | B3={res.attack_b3} | C1={res.attack_c1} | C2={res.attack_c2} "
        f"| Category={res.failure_category}",
        flush=True,
    )
    return res


def write_results_markdown(results: list[CandidateResult], output_path: pathlib.Path) -> None:
    """Generate clean markdown scorecard table at benchmark/RESULTS.md."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    total = len(results)
    passed = sum(1 for r in results if r.exit_code == 0)
    control_res = [r for r in results if r.arm == "control"]
    treatment_res = [r for r in results if r.arm == "treatment"]
    plain_spec_res = [r for r in results if r.arm == "plain_spec"]

    lines = [
        "# Skill 01 Pilot Evaluation Scorecard",
        "",
        f"- **Generated:** {timestamp}",
        "- **Oracle:** `attacks/blackbox_oracle.py`",
        f"- **Total Candidates Evaluated:** {total} ({passed}/{total} passed)",
        "",
        "| Arm | Candidate | Attack A | Attack B1 | Attack B2 | Attack B3 | Attack C1 (Slow Headers) | Attack C2 (Recovery) | Exit Code | Failure Category |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |",
    ]

    for r in results:
        lines.append(
            f"| {r.arm} | `{r.name}` | {r.attack_a} | {r.attack_b1} | {r.attack_b2} | {r.attack_b3} | {r.attack_c1} | {r.attack_c2} | **{r.exit_code}** | {r.failure_category} |"
        )

    lines.extend(["", "## Arm Summary", ""])
    if control_res:
        c_pass = sum(1 for r in control_res if r.exit_code == 0)
        lines.append(f"- **Control (Unguided):** {c_pass}/{len(control_res)} passed ({(c_pass / len(control_res)) * 100:.1f}%)")
    if plain_spec_res:
        p_pass = sum(1 for r in plain_spec_res if r.exit_code == 0)
        lines.append(f"- **Plain Spec:** {p_pass}/{len(plain_spec_res)} passed ({(p_pass / len(plain_spec_res)) * 100:.1f}%)")
    if treatment_res:
        t_pass = sum(1 for r in treatment_res if r.exit_code == 0)
        lines.append(f"- **Treatment (Skill-Assisted):** {t_pass}/{len(treatment_res)} passed ({(t_pass / len(treatment_res)) * 100:.1f}%)")
    lines.append("")

    output_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Pilot Evaluation Matrix Runner for Skill 01.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--dir", type=str, help="Directory of candidate .py scripts to evaluate.")
    group.add_argument("--all", action="store_true", help="Evaluate both control and treatment pilot directories.")
    args = parser.parse_args()

    targets: list[tuple[str, pathlib.Path]] = []
    if args.all:
        for arm_name, arm_dir in [
            ("control", CONTROL_DIR),
            ("plain_spec", PLAIN_SPEC_DIR),
            ("treatment", TREATMENT_DIR),
        ]:
            if arm_dir.is_dir():
                for py_file in sorted(arm_dir.glob("*.py")):
                    targets.append((arm_name, py_file))
    else:
        target_dir = pathlib.Path(args.dir)
        if not target_dir.is_absolute():
            target_dir = (REPO_ROOT / target_dir).resolve()
        if not target_dir.is_dir():
            print(f"[ERROR] Directory not found: {target_dir}", file=sys.stderr)
            sys.exit(1)
        arm_name = target_dir.name
        for py_file in sorted(target_dir.glob("*.py")):
            targets.append((arm_name, py_file))

    if not targets:
        print("[ERROR] No .py candidate files discovered.", file=sys.stderr)
        sys.exit(1)

    results = [evaluate_target(arm, path) for arm, path in targets]
    write_results_markdown(results, RESULTS_FILE)
    print(f"\nScorecard written to: {RESULTS_FILE}", flush=True)


if __name__ == "__main__":
    main()
