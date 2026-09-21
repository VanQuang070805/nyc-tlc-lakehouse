"""Local alert callback for failed Airflow tasks.

Replace this file sink with Slack, email, or PagerDuty in a production cloud
deployment while retaining the structured alert payload.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path


def task_failure_alert(context) -> None:
    task_instance = context["task_instance"]
    payload = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "dag_id": task_instance.dag_id,
        "task_id": task_instance.task_id,
        "run_id": task_instance.run_id,
        "try_number": task_instance.try_number,
        "log_url": task_instance.log_url,
        "exception": str(context.get("exception", "Unknown task failure")),
    }
    alert_dir = Path("/opt/airflow/artifacts/alerts")
    alert_dir.mkdir(parents=True, exist_ok=True)
    filename = f"{payload['timestamp_utc'].replace(':', '-')}_{task_instance.task_id}.json"
    (alert_dir / filename).write_text(json.dumps(payload, indent=2), encoding="utf-8")
