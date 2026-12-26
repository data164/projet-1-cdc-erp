"""Turn the raw changes of the three ERPs into one common model.

raw events -> common format -> valid or rejected -> last valid version of each row -> unified tables

Nothing is ignored in silence: a change is either applied, or written in rejected_changes with its reason.
"""

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from unify.events import apply_truncates, position, read_initial_copies, read_raw_changes, remove_duplicates, union_all

MONEY = "decimal(12,2)"
PARTITIONS = 4  # the data is small: reading hundreds of tiny pieces would take longer than the work itself


@dataclass
class Unified:
    tables: dict[str, DataFrame]
    rejects: DataFrame
    counts: dict[str, int]
    last_commits: dict[str, int]  # by ERP: the position in the journal up to which these tables are up to date


def build(spark: SparkSession, lake: Path, config: dict) -> Unified:
    copies, starts = read_initial_copies(spark, lake, list(config["sources"]))
    raw = read_raw_changes(spark, lake, starts).coalesce(PARTITIONS).cache()
    unique = remove_duplicates(raw)
    events = apply_truncates(copies.unionByName(unique)).coalesce(PARTITIONS).cache()

    versions = {
        "customers": normalize(events, config, "customers", customer_columns),
        "products": normalize(events, config, "products", product_columns(spark, config)),
        "orders": normalize(events, config, "orders", order_columns(config)),
        "order_lines": normalize(events, config, "order_lines", line_columns(spark, config)),
    }
    versions = {entity: version.coalesce(PARTITIONS).cache() for entity, version in versions.items()}
    state = {entity: last_valid_version(version) for entity, version in versions.items()}
    rejects = [rejected_versions(version) for version in versions.values()]

    orders, lines = state["orders"], state["order_lines"]
    lines, orphans = convert_lines(lines, orders)
    rejects = union_all([*rejects, orphans]).cache()
    open_line_rejects = (
        rejects.where("entity = 'order_lines' AND NOT corrected_later")
        .groupBy("source", F.col("order_key").alias("source_key"))
        .agg(F.countDistinct("rejected_key").cast("int").alias("rejected_lines"))
    )
    orders = orders.join(open_line_rejects, ["source", "source_key"], "left").fillna({"rejected_lines": 0})

    common_id = F.concat_ws(":", "source", "source_key")
    tables = {
        "customers": state["customers"].select(
            common_id.alias("customer_id"), "source_key", "name", "city", "country", "modified_at", "source"),
        "products": state["products"].select(
            "product_id", "source_key", "name", "family", "list_price", "list_price_currency", "list_price_eur",
            "modified_at", "source"),
        "orders": orders.select(
            common_id.alias("order_id"), "source_key", F.concat_ws(":", "source", "customer_key").alias("customer_id"),
            "order_date", "status", "currency", "units_per_eur", "rejected_lines", "modified_at", "source"),
        "order_lines": lines,
    }
    # Every event must be in exactly one of the two groups: applied or rejected
    problem_count = F.size("problems")
    totals = union_all([version.select("problems") for version in versions.values()]).agg(
        F.count("*").alias("events"),
        F.count_if(problem_count == 0).alias("events_applied"),
        F.count_if(problem_count > 0).alias("events_rejected"),
    ).first().asDict()
    received = raw.agg(
        F.count("*").alias("raw_changes"),
        (F.count("*") - F.count_distinct("source", "commit_lsn", "seq")).alias("duplicates_removed"),
    ).first().asDict()
    counts = {**received, **totals}
    newest = {row["source"]: row["lsn"] for row in raw.groupBy("source").agg(F.max("commit_lsn").alias("lsn")).collect()}
    return Unified(tables, rejects.drop("order_key", "rejected_key"), counts, {**starts, **newest})


# ---------- Common format ----------


def normalize(events: DataFrame, config: dict, entity: str, columns) -> DataFrame:
    """Translate the events of one kind of table, ERP by ERP, then put them together."""
    frames = []
    for source, rules in config["sources"].items():
        table = rules["tables"][entity]
        selected = events.where((F.col("source") == source) & (F.col("table") == table["name"]))
        keyed = with_key(selected, table["primary_key"])
        text = keyed.select(
            "*", *[F.trim(F.col("row")[column]).alias(name) for name, column in table["columns"].items()]
        )
        typed, checks = columns(text, rules)
        problems = [problem("missing_key", F.col("source_key").isNull(), F.to_json("key"))]
        # A delete only carries a key: there is no value to check
        problems += [F.when(F.col("action") != "delete", check) for check in checks]
        frames.append(
            typed.withColumn("problems", F.filter(F.array(*problems), lambda item: item.isNotNull()))
            .withColumn("modified_at", F.col("modified_at").try_cast("timestamp"))
            .withColumn("raw", F.to_json(F.coalesce("row", "key")))
            .drop("key", "row").withColumnRenamed("table", "source_table")
            .withColumn("entity", F.lit(entity))
        )
    return union_all(frames)


def with_key(events: DataFrame, primary_key: list[str]) -> DataFrame:
    def key_of(values: str) -> Column:
        parts = [F.col(values)[column] for column in primary_key]
        is_missing = F.lit(False)
        for part in parts:
            is_missing = is_missing | F.coalesce(F.trim(part) == "", F.lit(True))
        return F.when(~is_missing, F.concat_ws("/", *parts))

    keyed = events.withColumn("old_key", key_of("key")).withColumn(
        "source_key", F.when(F.col("action") == "delete", key_of("key")).otherwise(key_of("row")))
    # If the key itself changes, the row leaves its old key
    moved = keyed.where("action = 'update' AND old_key <> source_key").withColumn("action", F.lit("delete"))
    return keyed.unionByName(moved.withColumn("source_key", F.col("old_key"))).drop("old_key")


def problem(reason: str, condition: Column, value: Column) -> Column:
    """NULL if everything is fine, otherwise the reason and the value found in the ERP."""
    return F.when(condition, F.struct(F.lit(reason).alias("reason"), F.coalesce(value, F.lit("(empty)")).alias("value")))


def to_money(column: str, rules: dict) -> Column:
    """'12,50' (text, Germany) and '12.50' become the same exact decimal. NULL if unreadable."""
    return F.translate(F.col(column), rules["decimal_separator"], ".").try_cast(MONEY)


def price_problems(column: str, typed: str) -> list[Column]:
    return [
        problem("unreadable_price", F.col(typed).isNull(), F.col(column)),
        problem("negative_price", F.col(typed) < 0, F.col(column)),
    ]


def lookup(values: dict, column: str) -> Column:
    """Value from the configuration, or NULL if it is not listed."""
    result = F.lit(None).cast("string")
    for key, value in values.items():
        result = F.when(F.col(column) == key, F.lit(value)).otherwise(result)
    return result


def to_eur(amount: str, units_per_eur: str) -> Column:
    return F.round(F.col(amount) / F.col(units_per_eur), 2).cast(MONEY)


def customer_columns(text: DataFrame, rules: dict):
    return text, []


def product_columns(spark: SparkSession, config: dict):
    mapping = _product_mapping(spark, config)
    units = config["exchange_rates"]["units_per_eur"]

    def columns(text: DataFrame, rules: dict):
        currency = rules["list_price_currency"]
        typed = (
            text.join(mapping.withColumnRenamed("product_key", "source_key"), ["source", "source_key"], "left")
            .withColumn("price_text", F.col("list_price")).withColumn("list_price", to_money("list_price", rules))
            .withColumn("list_price_currency", F.lit(currency))
            .withColumn("units_per_eur", F.lit(units[currency]).cast(MONEY))
            .withColumn("list_price_eur", to_eur("list_price", "units_per_eur"))
        )
        unknown = problem("unknown_product", F.col("product_id").isNull(), F.col("source_key"))
        return typed, [unknown, *price_problems("price_text", "list_price")]

    return columns


def order_columns(config: dict):
    units = config["exchange_rates"]["units_per_eur"]

    def columns(text: DataFrame, rules: dict):
        typed = (
            text.withColumn("date_text", F.col("order_date")).withColumn("status_text", F.col("status"))
            .withColumn("order_date", F.try_to_timestamp("order_date", F.lit(rules["date_format"])).cast("date"))
            .withColumn("status", lookup(rules["statuses"], "status"))
            .withColumn("units_per_eur", lookup(units, "currency").cast(MONEY))
        )
        return typed, [
            problem("unreadable_date", F.col("order_date").isNull(), F.col("date_text")),
            problem("unknown_status", F.col("status").isNull(), F.col("status_text")),
            problem("unknown_currency", F.col("units_per_eur").isNull(), F.col("currency")),
        ]

    return columns


def line_columns(spark: SparkSession, config: dict):
    mapping = _product_mapping(spark, config)

    def columns(text: DataFrame, rules: dict):
        typed = (
            text.join(mapping, ["source", "product_key"], "left")
            .withColumn("price_text", F.col("unit_price")).withColumn("unit_price", to_money("unit_price", rules))
            .withColumn("quantity_text", F.col("quantity")).withColumn("quantity", F.col("quantity").try_cast("int"))
        )
        return typed, [
            problem("unknown_product", F.col("product_id").isNull(), F.col("product_key")),
            problem("invalid_quantity", F.coalesce(F.col("quantity") <= 0, F.lit(True)), F.col("quantity_text")),
            *price_problems("price_text", "unit_price"),
        ]

    return columns


def _product_mapping(spark: SparkSession, config: dict) -> DataFrame:
    return F.broadcast(spark.createDataFrame(config["product_mapping"], "source string, product_key string, product_id string"))


# ---------- Apply or reject ----------


def last_valid_version(versions: DataFrame) -> DataFrame:
    """Keep the most recent valid event of each row. If it is a delete, the row is gone."""
    newest_first = Window.partitionBy("source", "source_key").orderBy(F.desc("commit_lsn"), F.desc("seq"))
    return (
        versions.where(F.size("problems") == 0)
        .withColumn("rank", F.row_number().over(newest_first))
        .where("rank = 1 AND action <> 'delete'").drop("rank")
    )


def rejected_versions(versions: DataFrame) -> DataFrame:
    """One row per rejected change and per reason."""
    last_valid = (
        versions.where(F.size("problems") == 0).groupBy("source", "source_key").agg(F.max(position()).alias("last_valid"))
    )
    order_key = F.col("order_key") if "order_key" in versions.columns else F.lit(None).cast("string")
    return (
        versions.where(F.size("problems") > 0)
        .join(last_valid, ["source", "source_key"], "left")
        .withColumn("problem", F.explode("problems"))
        .select(
            "source", "entity", "source_table", "source_key", "action", F.col("problem.reason").alias("reason"),
            F.col("problem.value").alias("rejected_value"),
            F.coalesce(F.col("last_valid") > position(), F.lit(False)).alias("corrected_later"),
            "commit_lsn", "seq", "committed_at", "raw",
            order_key.alias("order_key"), F.col("source_key").alias("rejected_key"),
        )
    )


def convert_lines(lines: DataFrame, orders: DataFrame) -> tuple[DataFrame, DataFrame]:
    """The currency is on the order, not on the line. A line without its order cannot be used."""
    parents = orders.select("source", F.col("source_key").alias("order_key"), "currency", "units_per_eur")
    joined = lines.join(parents, ["source", "order_key"], "left").withColumn(
        "unit_price_eur", to_eur("unit_price", "units_per_eur"))
    has_order = F.col("units_per_eur").isNotNull()
    unified = joined.where(has_order).select(
        F.concat_ws(":", "source", "source_key").alias("line_id"), F.concat_ws(":", "source", "order_key").alias("order_id"),
        "product_id", "quantity", "unit_price", "currency", "unit_price_eur",
        (F.col("unit_price_eur") * F.col("quantity")).cast("decimal(14,2)").alias("amount_eur"), "modified_at", "source",
    )
    orphans = joined.where(~has_order).select(
        "source", "entity", "source_table", "source_key", "action", F.lit("order_rejected").alias("reason"),
        F.col("order_key").alias("rejected_value"), F.lit(False).alias("corrected_later"),
        "commit_lsn", "seq", "committed_at", "raw", "order_key", F.col("source_key").alias("rejected_key"),
    )
    return unified, orphans
