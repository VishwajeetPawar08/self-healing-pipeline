import json
import os
import traceback
from datetime import datetime, timezone

FOLDER = "/opt/airflow/data/failures"


def save_failure_report(context):
    ti = context["ti"]
    error = context.get("exception")
    now = datetime.now(timezone.utc)

    details = ""
    if isinstance(error, BaseException):
        details = "".join(traceback.format_exception(error))

    report = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": ti.run_id,
        "attempts": ti.try_number,
        "failed_at": now.isoformat(),
        "error_type": type(error).__name__,
        "error_message": str(error),
        "traceback": details,
    }

    os.makedirs(FOLDER, exist_ok=True)
    name = f"{ti.dag_id}_{ti.task_id}_{now:%Y%m%d_%H%M%S}.json"
    with open(f"{FOLDER}/{name}", "w") as f:
        json.dump(report, f, indent=2)