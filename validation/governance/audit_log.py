"""Small, secret-safe operational audit log for pipeline tasks."""

from __future__ import annotations

import json
import os
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from ingestion.python.ingest_landing import make_s3_client

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_LOCAL_LOG = PROJECT_ROOT / "data" / "metadata" / "pipeline_runs.jsonl"


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def sanitize_error(error: BaseException) -> str:
    message = f"{type(error).__name__}: {error}"
    for secret_name in (
        "MINIO_ROOT_PASSWORD",
        "MINIO_SECRET_KEY",
        "CLICKHOUSE_PASSWORD",
    ):
        secret = os.getenv(secret_name)
        if secret:
            message = message.replace(secret, "***")
    return message[:4000]


def append_local_event(event: dict[str, Any], path: Path = DEFAULT_LOCAL_LOG) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = path.read_text(encoding="utf-8") if path.exists() else ""
    payload = existing + json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n"
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", delete=False, dir=path.parent, prefix=f".{path.name}."
    ) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    temporary.replace(path)


def upload_event(event: dict[str, Any]) -> str:
    bucket = os.getenv("MINIO_BUCKET", "lakehouse")
    run_id = str(event["run_id"])
    timestamp = str(event["event_ts_utc"]).replace(":", "").replace("-", "")
    key = f"audit/pipeline_runs/{run_id}/{timestamp}-{event['status']}.json"
    make_s3_client().put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(event, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{bucket}/{key}"


@contextmanager
def audited_task(
    run_id: str,
    task_name: str,
    cleanup: Callable[[], None] | None = None,
    details: dict[str, Any] | None = None,
) -> Iterator[dict[str, Any]]:
    """Record start/success/failure and invoke scoped cleanup on failure."""
    started = time.monotonic()
    mutable_details = dict(details or {})
    start_event = {
        "run_id": run_id,
        "task_name": task_name,
        "status": "started",
        "event_ts_utc": utc_iso(),
        "details": mutable_details,
    }
    append_local_event(start_event)
    try:
        yield mutable_details
    except Exception as error:
        cleanup_status = "not_configured"
        cleanup_error = ""
        if cleanup is not None:
            try:
                cleanup()
                cleanup_status = "completed"
            except Exception as cleanup_exception:  # preserve the original failure
                cleanup_status = "failed"
                cleanup_error = sanitize_error(cleanup_exception)
        event = {
            "run_id": run_id,
            "task_name": task_name,
            "status": "failed",
            "event_ts_utc": utc_iso(),
            "duration_seconds": round(time.monotonic() - started, 3),
            "error": sanitize_error(error),
            "cleanup_status": cleanup_status,
            "cleanup_error": cleanup_error,
            "details": mutable_details,
        }
        append_local_event(event)
        try:
            upload_event(event)
        except Exception:
            # A logging outage must not hide or replace the original task error.
            pass
        raise
    else:
        event = {
            "run_id": run_id,
            "task_name": task_name,
            "status": "succeeded",
            "event_ts_utc": utc_iso(),
            "duration_seconds": round(time.monotonic() - started, 3),
            "details": mutable_details,
        }
        append_local_event(event)
        try:
            upload_event(event)
        except Exception:
            pass
