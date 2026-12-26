"""docker compose run --rm spark            (rebuilds the unified layer from the raw files)"""

import json
import time
from pathlib import Path

from unify.config import load_config
from unify.pipeline import build
from unify.session import create_session

RAW, UNIFIED = Path("data/lake/raw_cdc"), Path("data/lake/unified")
POSITION = Path("data/lake/reports/unified_position.json")  # read by the publication, to measure the lag


def main() -> None:
    started = time.monotonic()
    spark = create_session()
    result = build(spark, RAW, load_config())
    if result.counts["events"] != result.counts["events_applied"] + result.counts["events_rejected"]:
        raise SystemExit(f"some events are neither applied nor rejected: {result.counts}")
    for name, table in result.tables.items():
        table.write.mode("overwrite").partitionBy("source").parquet(str(UNIFIED / name))
    # One file, not partitioned: an empty table must still have its columns
    result.rejects.coalesce(1).write.mode("overwrite").parquet(str(UNIFIED / "rejected_changes"))
    for label, count in result.counts.items():
        print(f"{label:<20} {count:>7}")
    for name in [*result.tables, "rejected_changes"]:
        spark.read.parquet(str(UNIFIED / name)).createOrReplaceTempView(name)
        print(f"unified {name:<17} {spark.table(name).count():>7}")
    POSITION.parent.mkdir(parents=True, exist_ok=True)
    POSITION.write_text(json.dumps(result.last_commits), encoding="utf-8")
    print(f"done in {time.monotonic() - started:.0f} s")


if __name__ == "__main__":
    main()
