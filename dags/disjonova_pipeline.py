"""From the raw changes to the figures of the management.

    check_journal  >>  unify  >>  quality_check  >>  publish

Airflow does NOT start the CDC reader: it never ends, so it is a permanent service (see docker-compose.yml).
Airflow only checks that it is alive. If quality_check fails, publish does not run and the management
keeps the last valid figures.
"""

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = "/opt/project"
SPARK_PYTHONPATH = f"{PROJECT}:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip"
ALERTS = Path(PROJECT) / "data" / "lake" / "reports" / "alerts.jsonl"
OUTPUTS = Path("/tmp/disjonova")  # what each task printed, to put the real reason in the alert
sys.path.insert(0, PROJECT)

from common.failure import failure_reason  # noqa: E402  (needs the line above)


def write_alert(context) -> None:
    """Called when a task has failed for good, after its retries. An e-mail or a chat message could go here."""
    task = context["task_instance"]
    output = OUTPUTS / f"{task.task_id}.txt"
    reason = failure_reason(output.read_text(encoding="utf-8", errors="replace")) if output.exists() else ""
    ALERTS.parent.mkdir(parents=True, exist_ok=True)
    with ALERTS.open("a", encoding="utf-8") as file:
        file.write(json.dumps({
            "at": datetime.now(timezone.utc).isoformat(), "task": task.task_id, "run": context["run_id"],
            "reason": reason, "error": str(context.get("exception")),
        }, ensure_ascii=False) + "\n")


def python_module(task_id: str, module: str, **options) -> BashOperator:
    # tee keeps a copy of the output. pipefail: the task still fails if the program fails.
    # One file per task is enough, because there is only one run at a time
    command = f"mkdir -p {OUTPUTS}; set -o pipefail; python3 -m {module} 2>&1 | tee {OUTPUTS}/{task_id}.txt"
    return BashOperator(
        task_id=task_id, bash_command=command, cwd=PROJECT, append_env=True,
        env={"PYTHONPATH": SPARK_PYTHONPATH}, **options,
    )


with DAG(
    dag_id="disjonova_pipeline",
    description="Raw changes -> unified -> quality check -> star schema",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 26, tzinfo=timezone.utc),
    catchup=False,  # everything is rebuilt at each run: replaying the past would be useless
    max_active_runs=1,  # two runs at once would write the same files
    dagrun_timeout=timedelta(minutes=20),
    default_args={
        "retries": 2, "retry_delay": timedelta(seconds=20), "execution_timeout": timedelta(minutes=10),
        "on_failure_callback": write_alert,
    },
    tags=["disjonova"],
) as dag:
    check_journal = python_module("check_journal", "cdc check")
    unify = python_module("unify", "unify")
    # Same data, same result: trying again would only waste time
    quality_check = python_module("quality_check", "quality", retries=0)
    publish = python_module("publish", "analytics")

    check_journal >> unify >> quality_check >> publish
