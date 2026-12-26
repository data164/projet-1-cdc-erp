"""Star schema: one fact table in the middle, the dimensions around it.

            dim_date
               |
dim_customer - fact_order_lines - dim_product

One row of fact_order_lines = one line of an order. That is its grain.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

KEYS = {"dim_date": "date_key", "dim_customer": "customer_id", "dim_product": "product_id", "fact_order_lines": "line_id"}


def date_key(column: str) -> Column:
    """2027-01-15 becomes 20270115: short, readable and in the right order."""
    return F.date_format(column, "yyyyMMdd").cast("int")


def build_star(spark: SparkSession, unified: dict[str, DataFrame], config: dict) -> dict[str, DataFrame]:
    return {
        "dim_date": build_dates(unified["orders"]),
        "dim_customer": build_customers(unified["customers"], config["country_names"]),
        "dim_product": build_products(unified["products"], config["product_name_source"]),
        "fact_order_lines": build_facts(unified["orders"], unified["order_lines"]),
    }


def build_dates(orders: DataFrame) -> DataFrame:
    """Every day of the years found in the orders, even the days without any order."""
    limits = orders.agg(F.min("order_date").alias("first"), F.max("order_date").alias("last"))
    days = limits.select(F.explode(F.sequence(
        F.trunc("first", "year"), F.last_day(F.add_months(F.trunc("last", "year"), 11)), F.expr("interval 1 day")
    )).alias("date"))
    return days.select(
        date_key("date").alias("date_key"), "date", F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.month("date").alias("month"), F.date_format("date", "yyyy-MM").alias("year_month"),
        F.weekday("date").alias("weekday"),  # 0 = Monday
    )


def build_customers(customers: DataFrame, country_names: dict[str, str]) -> DataFrame:
    country_name = F.col("country")  # a country without a name keeps its code
    for code, name in country_names.items():
        country_name = F.when(F.col("country") == code, F.lit(name)).otherwise(country_name)
    return customers.select(
        "customer_id", F.col("name").alias("customer_name"), "city", F.col("country").alias("country_code"),
        country_name.alias("country_name"), F.col("source").alias("source_erp"),
    )


def build_products(products: DataFrame, name_source: str) -> DataFrame:
    """One row per product. The three ERPs describe it in three languages: one of them is the reference."""
    return products.groupBy("product_id").agg(
        F.coalesce(F.max(F.when(F.col("source") == name_source, F.col("name"))), F.max("name")).alias("product_name"),
        F.coalesce(F.max(F.when(F.col("source") == name_source, F.col("family"))), F.max("family")).alias("family"),
    )


def build_facts(orders: DataFrame, lines: DataFrame) -> DataFrame:
    orders = orders.select("order_id", "customer_id", "order_date", "status")
    return lines.join(orders, "order_id").select(
        "line_id", "order_id", date_key("order_date").alias("date_key"), "customer_id", "product_id",
        "status", "quantity", "unit_price_eur", "amount_eur",
        # The only definition of a sale: every line, except those of cancelled orders
        F.when(F.col("status") == "cancelled", F.lit(0)).otherwise(F.col("amount_eur")).cast("decimal(14,2)").alias("sales_eur"),
        F.col("unit_price").alias("original_unit_price"), F.col("currency").alias("original_currency"),
        F.col("source").alias("source_erp"),
    )


def check_star(star: dict[str, DataFrame], unified: dict[str, DataFrame]) -> list[str]:
    """Problems that must stop the publication. An empty list means that everything is fine."""
    problems = []
    for name, key in KEYS.items():
        counts = star[name].agg(F.count("*").alias("rows"), F.count_distinct(key).alias("keys")).first()
        if counts["rows"] != counts["keys"]:
            problems.append(f"{name}: {counts['rows']} rows but {counts['keys']} different {key}")
    facts = star["fact_order_lines"]
    for name in ("dim_date", "dim_customer", "dim_product"):
        orphans = facts.join(star[name], KEYS[name], "left_anti").count()
        if orphans:
            problems.append(f"fact_order_lines: {orphans} rows without {name}")
    before = unified["order_lines"].agg(F.count("*"), F.sum("amount_eur")).first()
    after = facts.agg(F.count("*"), F.sum("amount_eur")).first()
    if tuple(before) != tuple(after):
        problems.append(f"lines and amount changed: {tuple(before)} before, {tuple(after)} after")
    return problems
