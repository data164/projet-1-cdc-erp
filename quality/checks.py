"""Blocking check, between the unified layer and the star schema.

A few rejected orders are normal. Many at once mean that something is broken: better yesterday's right
figures than today's wrong ones. Each rule returns what it measured, and whether it passes.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    measured: str


def run_checks(unified: dict[str, DataFrame], rejects: DataFrame, published: DataFrame | None, limits: dict) -> list[Check]:
    orders, lines = unified["orders"].cache(), unified["order_lines"].cache()
    return [
        *unique_keys(orders, "order_id"),
        *unique_keys(lines, "line_id"),
        *lines_have_an_order(lines, orders),
        *rejected_orders(orders, rejects, limits["max_rejected_orders_percent"]),
        *order_drop(orders, published, limits["max_order_drop_percent"]),
    ]


def unique_keys(table: DataFrame, key: str) -> list[Check]:
    rows, keys = table.agg(F.count("*"), F.count_distinct(key)).first()
    return [Check(f"{key} is unique", rows > 0 and rows == keys, f"{rows} rows, {keys} keys")]


def lines_have_an_order(lines: DataFrame, orders: DataFrame) -> list[Check]:
    orphans = lines.join(orders, "order_id", "left_anti").count()
    return [Check("every line has its order", orphans == 0, f"{orphans} lines without order")]


def rejected_orders(orders: DataFrame, rejects: DataFrame, limit: float) -> list[Check]:
    """By ERP, otherwise two healthy ERPs could hide a broken one. Repaired orders do not count."""
    totals = {row["source"]: row["count"] for row in orders.groupBy("source").count().collect()}
    rejected = {
        row["source"]: row["rejected"]
        for row in rejects.where("entity = 'orders' AND NOT corrected_later")
        .groupBy("source").agg(F.count_distinct("source_key").alias("rejected")).collect()
    }
    checks = []
    for source in sorted(totals.keys() | rejected.keys()):
        count = rejected.get(source, 0)
        percent = 100 * count / max(totals.get(source, 0), 1)
        checks.append(Check(
            f"{source}: at most {limit} % of rejected orders", percent <= limit, f"{count} orders, {percent:.2f} %"))
    return checks


def order_drop(orders: DataFrame, published: DataFrame | None, limit: float) -> list[Check]:
    """Orders do not vanish by hundreds between two runs, unless a copy is incomplete."""
    if published is None:
        return []
    before = {row["source"]: row["n"] for row in published.groupBy("source").agg(F.count_distinct("order_id").alias("n")).collect()}
    now = {row["source"]: row["count"] for row in orders.groupBy("source").count().collect()}
    return [
        Check(f"{source}: orders drop by at most {limit} %", now.get(source, 0) >= count * (1 - limit / 100),
              f"{count} published, {now.get(source, 0)} now")
        for source, count in sorted(before.items())
    ]
