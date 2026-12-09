#!/usr/bin/env python3
"""
benchmark/skill01_rebuild/run_stability_matrix.py — 5x Stability Sweep across all 32 candidates.

Evaluates each of the 32 candidates in pilot_runs/ across 5 consecutive runs of
physical_oracle.py (160 runs total), saving incremental results to
benchmark/skill01_rebuild/stability_results.json.
"""

import json
import pathlib
import psutil
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent
PILOT_DIR = ROOT / "pilot_runs"
ORACLE = ROOT / "physical_oracle.py"
OUT_JSON = ROOT / "stability_results.json"

ARMS = ["control", "placebo", "one_line", "treatment"]


def cleanup_port_8000() -> None:
    for proc in psutil.process_iter(["pid", "name"]):
        try:
            for conn in proc.net_connections(kind="inet"):
                if conn.laddr and conn.laddr.port == 8000:
                    proc.kill()
        except Exception:
            pass


def main() -> None:
    if OUT_JSON.exists():
        data = json.loads(OUT_JSON.read_text(encoding="utf-8"))
        results = data.get("candidates", [])
    else:
        results = []

    done = {(r["arm"], r["name"]) for r in results}
    candidates = sorted(PILOT_DIR.rglob("*.py"))
    print(f"5x Stability Sweep: {len(candidates)} candidates ({len(done)} already completed).", flush=True)

    for p in candidates:
        arm = p.parent.name
        if (arm, p.name) in done:
            continue

        runs = []
        for idx in range(1, 6):
            cleanup_port_8000()
            try:
                r = subprocess.run(
                    [sys.executable, str(ORACLE), str(p)],
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                out = r.stdout + "\n" + r.stderr
                rc = r.returncode
            except subprocess.TimeoutExpired:
                out = "[TIMEOUT after 60s]"
                rc = 1
                cleanup_port_8000()

            fails = re.findall(r"\[FAIL\]\s+(Test \d+[^:]+):\s*(.+)", out)
            runs.append({
                "run": idx,
                "exit_code": rc,
                "fails": [{"test": t.strip(), "detail": d.strip()} for t, d in fails],
            })

        passes = sum(1 for x in runs if x["exit_code"] == 0)
        entry = {"arm": arm, "name": p.name, "passes": passes, "total": 5, "runs": runs}
        results.append(entry)
        print(f"  [{arm:9s}] {p.name}: {passes}/5 passed", flush=True)

        # Compute arm summary and save incrementally
        arm_summary = {}
        for a in ARMS:
            arm_rows = [x for x in results if x["arm"] == a]
            total_runs = sum(x["total"] for x in arm_rows)
            total_passes = sum(x["passes"] for x in arm_rows)
            arm_summary[a] = {
                "candidates": len(arm_rows),
                "total_runs": total_runs,
                "total_passes": total_passes,
                "stability_pct": round(100.0 * total_passes / total_runs, 1) if total_runs else 0.0,
            }
        OUT_JSON.write_text(
            json.dumps({"arm_summary": arm_summary, "candidates": results}, indent=2),
            encoding="utf-8",
        )

    print("\n=== ARM STABILITY SUMMARY ===", flush=True)
    final_data = json.loads(OUT_JSON.read_text(encoding="utf-8"))
    for a in ARMS:
        s = final_data["arm_summary"][a]
        print(f"  {a:10s}: {s['total_passes']}/{s['total_runs']} ({s['stability_pct']}%)", flush=True)


if __name__ == "__main__":
    main()
