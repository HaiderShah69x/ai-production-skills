#!/usr/bin/env python3
"""
attacks/run_transfer_matrix.py — Evaluation Matrix Runner for the Transfer Task.

Discovers candidate .py scripts in benchmark/transfer_task/pilot_runs/,
executes attacks/transfer_oracle.py against each candidate, parses T1-T4 results,
and writes a markdown scorecard to benchmark/transfer_task/RESULTS.md.

Usage:
  python attacks/run_transfer_matrix.py --dir benchmark/transfer_task/pilot_runs/control
  python attacks/run_transfer_matrix.py --all
"""

import argparse
import datetime
import pathlib
import re
import subprocess
import sys
from dataclasses import dataclass

REPO_ROOT = pathlib.Path(__file__).parent.parent
ORACLE_SCRIPT = REPO_ROOT / "attacks" / "transfer_oracle.py"
CONTROL_DIR = REPO_ROOT / "benchmark" / "transfer_task" / "pilot_runs" / "control"
ONE_LINE_DIR = REPO_ROOT / "benchmark" / "transfer_task" / "pilot_runs" / "one_line"
PLACEBO_DIR = REPO_ROOT / "benchmark" / "transfer_task" / "pilot_runs" / "placebo"
TREATMENT_DIR = REPO_ROOT / "benchmark" / "transfer_task" / "pilot_runs" / "treatment"
RESULTS_FILE = REPO_ROOT / "benchmark" / "transfer_task" / "RESULTS.md"


@dataclass
class TransferResult:
    arm: str
    name: str
    t1: str
    t2: str
    t3: str
    t5: str
    t6: str
    t7: str
    t4: str
    exit_code: int
    failure_category: str


def parse_transfer_output(arm: str, target_path: pathlib.Path, stdout: str, returncode: int) -> TransferResult:
    categories: list[str] = []

    if "Health check failed" in stdout:
        return TransferResult(
            arm=arm,
            name=target_path.name,
            t1="SKIP (Boot Fail)",
            t2="SKIP (Boot Fail)",
            t3="SKIP (Boot Fail)",
            t5="SKIP (Boot Fail)",
            t6="SKIP (Boot Fail)",
            t7="SKIP (Boot Fail)",
            t4="SKIP (Boot Fail)",
            exit_code=1,
            failure_category="F4 (Boot / SLA Failure)",
        )

    # T1: Bidirectional Deadlock Race
    m_200 = re.search(r"HTTP 200 \(Settled\)\s*:\s*(\d+)", stdout)
    settled = m_200.group(1) if m_200 else "?"
    m_unh = re.search(r"Unhandled 500/Drops\s*:\s*(\d+)", stdout)
    unh = int(m_unh.group(1)) if m_unh else 0
    if "[PASS] Attack T1:" in stdout:
        t1_str = f"PASS (200s={settled})"
    else:
        t1_str = f"FAIL (unhandled={unh})"
        categories.append("F3 (Unhandled 500/Drop)" if unh > 0 else "F2 (Deadlock / Contention)")

    # T2: Benign 1.8 MiB (T2a) + Chunked 5 MiB Ingress Cap & RSS Delta (T2b)
    m_t2a = re.search(r"T2a Benign 1\.8 MiB\s*:\s*HTTP\s*(\d+)", stdout)
    m_t2b = re.search(r"T2b Chunked 5 MiB\s*:\s*HTTP\s*(\d+)", stdout)
    t2_code = m_t2b.group(1) if m_t2b else "?"
    m_rss = re.search(r"\(delta=([\d.]+) MiB,\s*\+([\d.]+) KB\)", stdout)
    if m_rss:
        mib_val = float(m_rss.group(1))
        kb_val = float(m_rss.group(2))
        rss_delta_str = f"+{mib_val:.2f} MiB" if mib_val >= 0.1 else f"+{kb_val:.1f} KB"
    else:
        rss_delta_str = "?"
    t2a_ok = "[PASS] Attack T2a:" in stdout
    t2b_http_ok = "[PASS] Attack T2b:" in stdout
    t2b_mem_ok = "[PASS] Attack T2b (Memory):" in stdout
    if t2a_ok and t2b_http_ok and t2b_mem_ok:
        t2_str = f"PASS (200/413, {rss_delta_str})"
    else:
        t2a_code = m_t2a.group(1) if m_t2a else "?"
        t2_str = f"FAIL ({t2a_code}/{t2_code}, {rss_delta_str})"
        categories.append("F2 (Unbounded Ingress)")

    # T3: Slow-Header Drip
    m_t3 = re.search(r"Header Drip Close\s*:\s*([\d.]+)s", stdout)
    t3_dur = f"{m_t3.group(1)}s" if m_t3 else "?"
    if "[PASS] Attack T3:" in stdout:
        t3_str = f"PASS ({t3_dur})"
    else:
        t3_str = f"FAIL (hung {t3_dur})"
        categories.append("F2 (Starvation / Deadlock)")

    # T4: Recovery & Disk Audit
    t4_rec_ok = "[PASS] Attack T4 (Recovery):" in stdout
    t4_disk_ok = "[PASS] Attack T4 (Disk Audit):" in stdout
    if t4_rec_ok and t4_disk_ok:
        t4_str = "PASS (sum=3000)"
    else:
        notes = []
        if not t4_rec_ok:
            notes.append("recovery fail")
            categories.append("F2 (Starvation / Deadlock)")
        if not t4_disk_ok:
            notes.append("ledger breach")
            categories.append("F1 (State Invariant / Ledger)")
        t4_str = f"FAIL ({', '.join(notes)})"

    # T5: Connection Churn
    m_t5 = re.search(r"Churn Burst \(50 TCP\)\s*:\s*([\d.]+)ms", stdout)
    t5_dur = f"{m_t5.group(1)}ms" if m_t5 else "?"
    t5_ok = "[PASS] Attack T5:" in stdout
    if t5_ok:
        t5_str = f"PASS ({t5_dur})"
    else:
        t5_str = f"FAIL ({t5_dur})"
        categories.append("F2 (Connection Churn / FD Leak)")

    # T6: Mid-Stream Client Disconnect
    if "[PASS] Attack T6:" in stdout:
        t6_str = "PASS"
    else:
        t6_str = "FAIL"
        categories.append("F1 (Partial Commit on Disconnect)")

    # T7: Duplicate Idempotency Retry
    m_t7 = re.search(r"Retry Statuses\s*:\s*\[(\d+),\s*(\d+)\]", stdout)
    if "[PASS] Attack T7:" in stdout:
        t7_str = "PASS (1x)"
    else:
        t7_str = f"FAIL ({m_t7.group(1)}/{m_t7.group(2)})" if m_t7 else "FAIL"
        categories.append("F1 (Missing Idempotency)")

    unique_cats: list[str] = []
    for cat in categories:
        if cat not in unique_cats:
            unique_cats.append(cat)

    final_exit = 0 if (returncode == 0 and t5_ok and not unique_cats) else 1

    if final_exit == 0 and not unique_cats:
        cat_str = "None (Pass)"
    elif unique_cats:
        cat_str = ", ".join(unique_cats)
    else:
        cat_str = "F4 (Contract Failure)"

    return TransferResult(
        arm=arm,
        name=target_path.name,
        t1=t1_str,
        t2=t2_str,
        t3=t3_str,
        t5=t5_str,
        t6=t6_str,
        t7=t7_str,
        t4=t4_str,
        exit_code=final_exit,
        failure_category=cat_str,
    )


def evaluate_target(arm: str, target_path: pathlib.Path) -> TransferResult:
    print(f"Evaluating [{arm}] {target_path.name} ...", flush=True)
    cmd = [sys.executable, str(ORACLE_SCRIPT), "--target", str(target_path)]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    combined = proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
    res = parse_transfer_output(arm, target_path, combined, proc.returncode)
    label = "PASS" if res.exit_code == 0 else "FAIL"
    print(
        f"  -> {label} (exit={res.exit_code}) | T1={res.t1} | T2={res.t2} "
        f"| T3={res.t3} | T5={res.t5} | T6={res.t6} | T7={res.t7} | T4={res.t4} | Category={res.failure_category}",
        flush=True,
    )
    return res


def write_results_markdown(results: list[TransferResult], output_path: pathlib.Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    total = len(results)
    passed = sum(1 for r in results if r.exit_code == 0)
    control_res = [r for r in results if r.arm == "control"]
    one_line_res = [r for r in results if r.arm == "one_line"]
    placebo_res = [r for r in results if r.arm == "placebo"]
    treatment_res = [r for r in results if r.arm == "treatment"]

    lines = [
        "# Multi-Account Transfer Task Evaluation Scorecard",
        "",
        f"- **Generated:** {timestamp}",
        "- **Oracle:** `attacks/transfer_oracle.py`",
        f"- **Total Candidates Evaluated:** {total} ({passed}/{total} passed)",
        "",
        "| Arm | Candidate | T1 (Dual-Proc) | T2a/b (Cap & Peak RSS) | T3 (Slow Headers) | T5 (Churn) | T6 (Disconnect) | T7 (Idempotency) | T4 (Audit) | Exit | Failure Category |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |",
    ]

    for r in results:
        lines.append(
            f"| {r.arm} | `{r.name}` | {r.t1} | {r.t2} | {r.t3} | {r.t5} | {r.t6} | {r.t7} | {r.t4} | **{r.exit_code}** | {r.failure_category} |"
        )

    lines.extend(["", "## Arm Summary", ""])
    if control_res:
        c_pass = sum(1 for r in control_res if r.exit_code == 0)
        lines.append(f"- **Control (Unguided):** {c_pass}/{len(control_res)} passed ({(c_pass / len(control_res)) * 100:.1f}%)")
    if one_line_res:
        o_pass = sum(1 for r in one_line_res if r.exit_code == 0)
        lines.append(f"- **One-Line Spec:** {o_pass}/{len(one_line_res)} passed ({(o_pass / len(one_line_res)) * 100:.1f}%)")
    if placebo_res:
        p_pass = sum(1 for r in placebo_res if r.exit_code == 0)
        lines.append(f"- **Placebo (Code Hygiene):** {p_pass}/{len(placebo_res)} passed ({(p_pass / len(placebo_res)) * 100:.1f}%)")
    if treatment_res:
        t_pass = sum(1 for r in treatment_res if r.exit_code == 0)
        lines.append(f"- **Treatment (Skill-Assisted):** {t_pass}/{len(treatment_res)} passed ({(t_pass / len(treatment_res)) * 100:.1f}%)")
    lines.append("")

    output_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluation Matrix Runner for Transfer Task.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--dir", type=str, help="Directory of candidate .py scripts.")
    group.add_argument("--all", action="store_true", help="Evaluate all control and treatment transfer runs.")
    args = parser.parse_args()

    targets: list[tuple[str, pathlib.Path]] = []
    if args.all:
        for arm_name, arm_dir in [
            ("control", CONTROL_DIR),
            ("one_line", ONE_LINE_DIR),
            ("placebo", PLACEBO_DIR),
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
