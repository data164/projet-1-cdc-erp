"""Measure the lag from the ERPs to the published tables, then the recovery after a crash of the CDC reader.

    python -m experiments.lag            about 40 minutes, with the "pipeline" services running

1. the generator changes the three ERPs all the time, Airflow runs every 5 minutes: normal lag;
2. the reader is killed for 5 minutes, then started again: recovery time;
3. the generator stops, and the last changes are published.
The result goes to data/lake/reports/lag.json
"""

import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake
from generator.database import PROJECT_ROOT
from generator.erps import ERPS
from measure.lag import PUBLICATIONS, read_publications, read_trips, summary

AIRFLOW_DAG = "http://127.0.0.1:8080/api/v2/dags/disjonova_pipeline"
REPORT = PROJECT_ROOT / "data" / "lake" / "reports" / "lag.json"
RATE = 0.2  # operations per second and per ERP
NORMAL_PUBLICATIONS, OUTAGE_SECONDS = 4, 300


def docker(*command: str) -> str:
    return subprocess.run(["docker", "compose", *command], check=True, capture_output=True, text=True, cwd=PROJECT_ROOT).stdout


def docker_time() -> datetime:
    """The clock of Docker, which dates everything else."""
    return datetime.fromisoformat(docker("exec", "-T", "erp_fr", "date", "-u", "+%Y-%m-%dT%H:%M:%S.%N").strip()[:26] + "+00:00")


def set_paused(paused: bool) -> None:
    request = urllib.request.Request(AIRFLOW_DAG, method="PATCH", data=json.dumps({"is_paused": paused}).encode(),
                                     headers={"Content-Type": "application/json"})
    urllib.request.urlopen(request).close()


def runs_in_progress() -> int:
    with urllib.request.urlopen(f"{AIRFLOW_DAG}/dagRuns?state=running&state=queued") as answer:
        return json.load(answer)["total_entries"]


def publication_count() -> int:
    return len(read_publications()) if PUBLICATIONS.exists() else 0


def wait_for(condition, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError
        time.sleep(3)


def all_trips(since: datetime) -> list:
    publications = read_publications()
    return [trip for erp in ERPS.values() for trip in read_trips(CdcLake(CDC_LAKE_DIRECTORY, erp), publications, since)]


def log(text: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {text}", flush=True)


def main() -> None:
    started_at = docker_time()
    generator = subprocess.Popen([sys.executable, "-m", "generator", "run", "--rate", str(RATE)], cwd=PROJECT_ROOT)
    set_paused(False)
    try:
        log("normal phase")
        target = publication_count() + NORMAL_PUBLICATIONS
        wait_for(lambda: publication_count() >= target, 3000)

        killed_at = docker_time()
        docker("kill", "cdc_reader")
        log("reader killed")
        time.sleep(OUTAGE_SECONDS)
        restarted_at = docker_time()
        docker("start", "cdc_reader")
        log("reader started again")
        time.sleep(30)
        outage = lambda: [t for t in all_trips(started_at) if killed_at <= t.committed_at <= restarted_at]
        wait_for(lambda: outage() and all(trip.published_at for trip in outage()), 1500)
        log("every change of the outage is published")
        target = publication_count() + 1
        wait_for(lambda: publication_count() >= target, 1500)
    finally:
        generator.terminate()
        generator.wait()
    log("generator stopped")
    time.sleep(20)
    wait_for(lambda: all(trip.published_at for trip in all_trips(started_at)), 1500)
    set_paused(True)
    wait_for(lambda: not runs_in_progress(), 600)

    trips = all_trips(started_at)
    during = [trip for trip in trips if killed_at <= trip.committed_at <= restarted_at]
    # A change made just before the crash may have been delayed by it: it is not "normal"
    normal = [trip for trip in trips if trip.published_at < killed_at or trip.committed_at > restarted_at]
    normal_ids = {(trip.source, trip.commit_lsn) for trip in normal}
    delayed = [trip for trip in trips if (trip.source, trip.commit_lsn) not in normal_ids]
    report = {
        "started_at": started_at.isoformat(), "killed_at": killed_at.isoformat(), "restarted_at": restarted_at.isoformat(),
        "normal": summary(normal), "delayed_by_the_outage": summary(delayed),
        "reader_caught_up_after_seconds": (max(t.received_at for t in during) - restarted_at).total_seconds(),
        "recovered_after_seconds": (max(t.published_at for t in delayed) - restarted_at).total_seconds(),
    }
    REPORT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
