"""python3 -m quality          stops with an error if one check fails, which blocks the next task in Airflow"""

import json
from datetime import datetime, timezone
from pathlib import Path

from analytics.__main__ import ANALYTICS
from quality.checks import run_checks
from unify.__main__ import UNIFIED
from unify.config import load_config
from unify.session import create_session

REPORT = Path("data/lake/reports/quality.json")


def main() -> None:
    spark = create_session()
    unified = {name: spark.read.parquet(str(UNIFIED / name)) for name in ("orders", "order_lines")}
    rejects = spark.read.parquet(str(UNIFIED / "rejected_changes"))
    published = None
    if (ANALYTICS / "fact_order_lines").exists():
        published = spark.read.parquet(str(ANALYTICS / "fact_order_lines")).withColumnRenamed("source_erp", "source")
    checks = run_checks(unified, rejects, published, load_config()["quality"])
    for check in checks:
        print(f"{'OK    ' if check.passed else 'FAILED'} {check.name:<48} {check.measured}")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps({
        "checked_at": datetime.now(timezone.utc).isoformat(), "passed": all(check.passed for check in checks),
        "checks": [vars(check) for check in checks],
    }, indent=2), encoding="utf-8")
    failed = [check.name for check in checks if not check.passed]
    if failed:
        raise SystemExit("QUALITY CHECK FAILED, nothing is published: " + "; ".join(failed))


if __name__ == "__main__":
    main()
