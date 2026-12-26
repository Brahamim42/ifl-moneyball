"""Export a compact, cloud-safe dbt health summary JSON from target/run_results.json.

This allows hosted Streamlit Community Cloud deployments (where dbt_project/target/
is gitignored) to display live dbt test pass/fail metrics and per-test details.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any, Optional

DEFAULT_RUN_RESULTS = Path("dbt_project/target/run_results.json")
DEFAULT_OUTPUT_PATH = Path("data/silver/dbt_health_summary.json")


def _extract_model_name(unique_id: str) -> str:
    """Infer the target dbt model name from a test unique_id."""
    known_models = [
        "mart_breakout_prospects",
        "mart_player_season_stats",
        "fact_match_appearances",
        "fact_match_events",
        "snap_players_scd2",
        "dim_leagues",
        "dim_players",
        "dim_teams",
        "dim_dates",
        "stg_appearances",
        "stg_matches",
        "stg_players",
    ]
    for model in known_models:
        if model in unique_id:
            return model
    if "scd2" in unique_id:
        return "snap_players_scd2"
    if "squad_size" in unique_id or "minutes_played" in unique_id or "future_matches" in unique_id:
        return "fact_match_appearances"
    if "breakout_index" in unique_id:
        return "mart_breakout_prospects"
    return "warehouse"


def build_dbt_health_summary(run_results: dict[str, Any]) -> dict[str, Any]:
    """Transform dbt run_results.json payload into a compact dashboard summary."""
    results = run_results.get("results", [])
    tests = [r for r in results if str(r.get("unique_id", "")).startswith("test.")]
    models = [r for r in results if str(r.get("unique_id", "")).startswith("model.")]
    snapshots = [r for r in results if str(r.get("unique_id", "")).startswith("snapshot.")]

    passed_tests = sum(1 for t in tests if t.get("status") in ("pass", "success"))
    failed_tests = sum(1 for t in tests if t.get("status") in ("fail", "error"))
    warned_tests = sum(1 for t in tests if t.get("status") == "warn")

    details: list[dict[str, Any]] = []
    for t in tests:
        uid = str(t.get("unique_id", ""))
        parts = uid.split(".")
        raw_name = parts[-2] if len(parts) >= 2 else uid
        status = str(t.get("status", "unknown"))
        details.append({
            "test_name": raw_name,
            "model_tested": _extract_model_name(uid),
            "status": "PASS" if status in ("pass", "success") else status.upper(),
            "duration_sec": round(float(t.get("execution_time") or 0.0), 3),
            "failures": int(t.get("failures") or 0),
        })

    # Sort failures/warnings first, then slowest tests
    status_order = {"FAIL": 0, "ERROR": 0, "WARN": 1, "PASS": 2}
    details.sort(key=lambda d: (status_order.get(d["status"], 3), d["model_tested"], d["test_name"]))

    generated_at = run_results.get("metadata", {}).get("generated_at") or datetime.now(timezone.utc).isoformat()
    return {
        "generated_at": generated_at,
        "elapsed_time": round(float(run_results.get("elapsed_time") or 0.0), 2),
        "models_count": len(models),
        "snapshots_count": len(snapshots),
        "total_tests": len(tests),
        "passed": passed_tests,
        "failed": failed_tests,
        "warned": warned_tests,
        "details": details,
    }


def export_dbt_health_summary(
    run_results_path: Path | str = DEFAULT_RUN_RESULTS,
    output_path: Path | str = DEFAULT_OUTPUT_PATH,
) -> Optional[dict[str, Any]]:
    """Read dbt run_results.json and write compact summary JSON."""
    src = Path(run_results_path)
    dst = Path(output_path)

    if not src.exists():
        print(f"dbt run_results.json not found at {src}; skipping export.", file=sys.stderr)
        return None

    with open(src, "r", encoding="utf-8") as f:
        payload = json.load(f)

    summary = build_dbt_health_summary(payload)
    dst.parent.mkdir(parents=True, exist_ok=True)
    with open(dst, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print(
        f"Exported dbt health summary to {dst}: "
        f"{summary['passed']}/{summary['total_tests']} tests passed "
        f"({summary['failed']} failed, {summary['elapsed_time']}s)"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Export compact dbt health summary JSON.")
    parser.add_argument("--input", type=Path, default=DEFAULT_RUN_RESULTS, help="Path to run_results.json")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH, help="Output summary JSON path")
    args = parser.parse_args()

    result = export_dbt_health_summary(args.input, args.output)
    if result is None:
        sys.exit(1)


if __name__ == "__main__":
    main()
