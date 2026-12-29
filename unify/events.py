"""Read the raw CDC files as one ordered list of events, without duplicates."""

import json
from functools import reduce
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

TEXT_MAP = "map<string,string>"
CHANGE_SCHEMA = f"source string, commit_lsn long, seq int, committed_at string, table string, action string, key {TEXT_MAP}, row {TEXT_MAP}"
EVENT_COLUMNS = ["source", "table", "commit_lsn", "seq", "committed_at", "action", "key", "row"]


def union_all(frames: list[DataFrame]) -> DataFrame:
    return reduce(DataFrame.unionByName, frames)


def read_initial_copies(spark: SparkSession, lake: Path, sources: list[str]) -> tuple[DataFrame, dict[str, int]]:
    """The rows of the last initial copies become 'insert' events, placed before every change.

    Also return the position where each copy was made: older changes are already in it.
    """
    starts, paths = {}, []
    for source in sources:
        directory = lake / "initial_copy" / f"source={source}"
        copy = json.loads((directory / "_initial_copies.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        starts[source] = copy["consistent_point"]
        paths += [str(directory / f"table={table}" / f"{starts[source]:016X}.jsonl") for table in copy["primary_keys"]]
    file_path = F.col("_metadata.file_path")
    rows = spark.read.text(paths).select(
        F.regexp_extract(file_path, "source=([^/]+)/", 1).alias("source"),
        F.regexp_extract(file_path, "table=([^/]+)/", 1).alias("table"),
        F.from_json("value", TEXT_MAP).alias("row"),
    )
    events = rows.select(
        "source", "table", start_of(starts).alias("commit_lsn"), F.lit(0).alias("seq"),
        F.lit(None).cast("string").alias("committed_at"), F.lit("insert").alias("action"), F.col("row").alias("key"), "row",
    )
    return events, starts


def read_raw_changes(spark: SparkSession, lake: Path, starts: dict[str, int]) -> DataFrame:
    # An ERP has no folder until its first change: right after the installation, there may be none at all
    folders = [lake / "changes" / f"source={source}" for source in starts]
    paths = [str(folder) for folder in folders if folder.exists()]
    if not paths:
        return spark.createDataFrame([], CHANGE_SCHEMA).select(EVENT_COLUMNS)
    changes = (
        spark.read.schema(CHANGE_SCHEMA)
        .option("recursiveFileLookup", "true").option("pathGlobFilter", "*.jsonl")
        .json(paths)
    )
    return changes.where(F.col("commit_lsn") >= start_of(starts)).select(EVENT_COLUMNS)


def start_of(starts: dict[str, int]) -> Column:
    result = F.lit(None).cast("long")
    for source, start in starts.items():
        result = F.when(F.col("source") == source, F.lit(start).cast("long")).otherwise(result)
    return result


def remove_duplicates(changes: DataFrame) -> DataFrame:
    """The reader delivers at least once. (source, commit_lsn, seq) identifies a change."""
    return changes.dropDuplicates(["source", "commit_lsn", "seq"])


def position() -> Column:
    """Place of an event in the history of its ERP. Structs are compared field by field."""
    return F.struct("commit_lsn", "seq")


def apply_truncates(events: DataFrame) -> DataFrame:
    """A TRUNCATE cancels everything that happened before it in the same table."""
    truncates = (
        events.where("action = 'truncate'").groupBy("source", "table").agg(F.max(position()).alias("truncated_at"))
    )
    return (
        events.where("action <> 'truncate'")
        .join(F.broadcast(truncates), ["source", "table"], "left")
        .where(F.col("truncated_at").isNull() | (position() > F.col("truncated_at")))
        .select(EVENT_COLUMNS)
    )
