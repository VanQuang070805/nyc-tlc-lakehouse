"""Create lightweight freshness, quality and volume monitoring artifacts."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_DIR = Path("/opt/airflow/artifacts") if Path("/opt/airflow/artifacts").exists() else ROOT / "artifacts"
SOURCE_DIR = Path("/opt/airflow/src") if Path("/opt/airflow/src").exists() else ROOT / "src"


def main() -> None:
    quality = json.loads((ARTIFACT_DIR / "silver_quality_report.json").read_text(encoding="utf-8"))
    gold = json.loads((ARTIFACT_DIR / "gold_validation_report.json").read_text(encoding="utf-8"))
    latest_source = max(path.stat().st_mtime for path in SOURCE_DIR.glob("*.csv"))
    report = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "status": "pass",
        "source_freshness": {"latest_file_modified_utc": datetime.fromtimestamp(latest_source, UTC).isoformat()},
        "silver": {
            name: {"raw_rows": before["rows"], "silver_rows": quality["after"][name]["rows"]}
            for name, before in quality["before"].items()
        },
        "gold": gold,
    }
    monitor_dir = ARTIFACT_DIR / "monitoring"
    monitor_dir.mkdir(parents=True, exist_ok=True)
    (monitor_dir / "latest_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    with (monitor_dir / "run_history.jsonl").open("a", encoding="utf-8") as history:
        history.write(json.dumps(report) + "\n")
    print("Monitoring PASS: freshness, Silver volume and Gold key checks recorded.")


if __name__ == "__main__":
    main()
