"""docker compose run --rm spark python3 -m analytics

Builds the star schema, checks it, answers the questions in SQL, then exports one Parquet file per table
for Power BI in data/export/powerbi/.
"""

import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

from analytics.star import build_star, check_star
from unify.__main__ import POSITION, UNIFIED
from unify.config import load_config
from unify.session import create_session

ANALYTICS, EXPORT = Path("data/lake/analytics"), Path("data/export/powerbi")
METHODS = Path("data/lake/reports/method_comparison.jsonl")  # written by experiments.euro_error
METHODS_SCHEMA = "source_erp string, country_name string, method string, measure string, amount_eur decimal(14,2), error_eur decimal(14,2)"
PUBLICATIONS = Path("data/lake/reports/publications.jsonl")
ANSWERS = Path("data/lake/reports/answers.json")  # python -m cloud check compares them with Athena
QUESTIONS = Path(__file__).parent / "questions"


def export_one_file(folder: Path, name: str) -> None:
    """Spark writes a folder with technical names. Power BI is easier with one named file."""
    EXPORT.mkdir(parents=True, exist_ok=True)
    (part,) = folder.glob("part-*.parquet")
    shutil.copyfile(part, EXPORT / f"{name}.parquet")


def record_publication() -> None:
    """When it was published, and up to which change of each ERP. measure.lag needs both."""
    with PUBLICATIONS.open("a", encoding="utf-8") as file:
        file.write(json.dumps({
            "published_at": datetime.now(timezone.utc).isoformat(),
            "last_commits": json.loads(POSITION.read_text(encoding="utf-8")),
        }) + "\n")


def main() -> None:
    started = time.monotonic()
    spark = create_session()
    unified = {name: spark.read.parquet(str(UNIFIED / name)) for name in ("customers", "products", "orders", "order_lines")}
    star = {name: table.coalesce(1).cache() for name, table in build_star(spark, unified, load_config()).items()}
    problems = check_star(star, unified)
    if problems:
        raise SystemExit("star schema not published:\n" + "\n".join(problems))

    tables = dict(star)
    if METHODS.exists():
        tables["method_comparison"] = spark.read.schema(METHODS_SCHEMA).json(str(METHODS)).coalesce(1)
    for name, table in tables.items():
        table.write.mode("overwrite").parquet(str(ANALYTICS / name))
        export_one_file(ANALYTICS / name, name)
        table.createOrReplaceTempView(name)
        print(f"{name:<18} {table.count():>6} rows")
    record_publication()
    answers = {}
    for path in sorted(QUESTIONS.glob("*.sql")):
        query = path.read_text(encoding="utf-8")
        print(f"\n===== {path.name}\n{query}")
        result = spark.sql(query)
        result.show(50, truncate=False)
        answers[path.stem] = [[None if value is None else str(value) for value in row] for row in result.collect()]
    rows = {name: spark.read.parquet(str(UNIFIED / name)).count() for name in [*unified, "rejected_changes"]}
    rows |= {name: table.count() for name, table in star.items()}
    ANSWERS.write_text(json.dumps({"rows": rows, "questions": answers}, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"done in {time.monotonic() - started:.0f} s")


if __name__ == "__main__":
    main()
