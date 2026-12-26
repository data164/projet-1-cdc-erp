"""Before / after for one order of each ERP, then the rejected changes.

    docker compose run --rm spark python3 -m unify.show
    docker compose run --rm spark python3 -m unify.show erp_fr:CMD-002499
"""

import json
import sys

from pyspark.sql import functions as F

from unify.__main__ import RAW, UNIFIED
from unify.config import load_config
from unify.events import position, read_initial_copies, read_raw_changes
from unify.session import create_session


def raw_rows(spark, config, source: str, order_key: str) -> list[tuple[str, dict]]:
    """Last version written by the ERP, untouched, for the order and its lines."""
    copy, starts = read_initial_copies(spark, RAW, [source])
    events = copy.unionByName(read_raw_changes(spark, RAW, starts))
    found = []
    for entity in ("orders", "order_lines"):
        table = config["sources"][source]["tables"][entity]
        column = table["columns"].get("order_key", table["primary_key"][0])
        rows = (
            events.where((F.col("table") == table["name"]) & (F.col("row")[column] == order_key))
            .groupBy(*[F.col("row")[key].alias(f"key{i}") for i, key in enumerate(table["primary_key"])])
            .agg(F.max_by("row", position()).alias("row")).collect()
        )
        found += sorted(((table["name"], row["row"]) for row in rows), key=lambda item: json.dumps(item[1]))
    return found


def main() -> None:
    spark, config = create_session(), load_config()
    orders, lines, rejects = (spark.read.parquet(str(UNIFIED / name)) for name in ("orders", "order_lines", "rejected_changes"))
    wanted = sys.argv[1:]
    if not wanted:  # one short order per ERP that contains the same product, a 16A circuit breaker
        candidates = lines.groupBy("source", "order_id").agg(
            F.count("*").alias("line_count"), F.max(F.col("product_id") == "PRD-002").alias("has_product"))
        wanted = [
            row["order_id"] for row in candidates.where("line_count = 2 AND has_product")
            .groupBy("source").agg(F.min("order_id").alias("order_id")).orderBy("source").collect()
        ]
    for order_id in wanted:
        source, order_key = order_id.split(":", 1)
        print(f"\n===== {order_id}\nBEFORE (raw)")
        for table, row in raw_rows(spark, config, source, order_key):
            print(f"  {table}: {json.dumps(row, ensure_ascii=False)}")
        print("AFTER (unified)")
        for name, table in (("orders", orders), ("order_lines", lines)):
            for row in table.where(F.col("order_id") == order_id).orderBy(table.columns[0]).toJSON().collect():
                print(f"  {name}: {row}")

    print("\n===== REJECTED CHANGES")
    rejects.groupBy("source", "entity", "reason").agg(
        F.count("*").alias("rejected"), F.sum(F.col("corrected_later").cast("int")).alias("corrected_later")
    ).orderBy("source", "entity", "reason").show(100, truncate=False)
    rejects.select("source", "source_table", F.substring("source_key", 1, 20).alias("key"), "reason", "rejected_value", "corrected_later") \
        .orderBy("source", "commit_lsn", "seq").show(100, truncate=False)


if __name__ == "__main__":
    main()
