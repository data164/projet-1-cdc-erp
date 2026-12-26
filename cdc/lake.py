"""Raw files of the CDC, in a local folder laid out like S3.

raw_cdc/initial_copy/source=erp_fr/table=commandes/<consistent_point>.jsonl
raw_cdc/changes/source=erp_fr/commit_date=2027-01-04/<first_lsn>_<last_lsn>.jsonl

A change can be written twice after a crash (at-least-once). Its identifier
(source, commit_lsn, seq) is always the same, so duplicates are removed when reading.
"""

import json
import os
from collections import defaultdict
from pathlib import Path

from common.rows import Rows, index_by_key
from generator.database import PROJECT_ROOT
from generator.erps import Erp

CDC_LAKE_DIRECTORY = PROJECT_ROOT / "data" / "lake" / "raw_cdc"


def write_safely(path: Path, records: list[dict]) -> None:
    """Really on disk, and never half-written: the final name only appears at the end."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as file:
        file.writelines(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)


def read_records(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as file:
        return [json.loads(line) for line in file]


def unique_in_order(changes: list[dict]) -> list[dict]:
    """Remove the changes received twice and sort them in the order of the commits."""
    by_id = {(change["commit_lsn"], change["seq"]): change for change in changes}
    return [by_id[change_id] for change_id in sorted(by_id)]


def apply_changes(copy: dict[str, Rows], changes: list[dict], primary_keys: dict[str, list[str]]) -> None:
    for change in changes:
        rows, key_columns = copy[change["table"]], primary_keys[change["table"]]
        if change["action"] == "truncate":
            rows.clear()
            continue
        old_row = rows.pop(tuple(change["key"][column] for column in key_columns), {})
        if change["action"] != "delete":
            new_row = {**old_row, **change["row"]}
            rows[tuple(new_row[column] for column in key_columns)] = new_row


class CdcLake:
    """The raw CDC files of one ERP."""

    def __init__(self, directory: Path, erp: Erp):
        self.erp = erp
        self.copy_directory = directory / "initial_copy" / f"source={erp.name}"
        self.changes_directory = directory / "changes" / f"source={erp.name}"
        self.manifest = self.copy_directory / "_initial_copies.jsonl"

    def initial_copy(self) -> dict | None:
        """The last finished initial copy. A new one replaces the previous state entirely."""
        return read_records(self.manifest)[-1] if self.manifest.exists() else None

    def write_initial_copy(self, details: dict, rows: dict[str, list[dict]]) -> None:
        for table_name, table_rows in rows.items():
            write_safely(self._copy_file(table_name, details["consistent_point"]), table_rows)
        previous = read_records(self.manifest) if self.manifest.exists() else []
        write_safely(self.manifest, [*previous, details])  # last: an unfinished copy does not count

    def write_changes(self, changes: list[dict]) -> None:
        by_date = defaultdict(list)
        for change in changes:
            by_date[change["committed_at"][:10]].append(change)
        for commit_date, day_changes in by_date.items():
            name = f"{day_changes[0]['commit_lsn']:016X}_{day_changes[-1]['commit_lsn']:016X}.jsonl"
            write_safely(self.changes_directory / f"commit_date={commit_date}" / name, day_changes)

    def read_changes(self) -> list[dict]:
        """Every change written since the last initial copy, duplicates included."""
        start = self.initial_copy()["consistent_point"]
        files = sorted(self.changes_directory.glob("commit_date=*/*.jsonl"))
        return [change for path in files for change in read_records(path) if change["commit_lsn"] >= start]

    def rebuild_copy(self) -> dict[str, Rows]:
        details = self.initial_copy()
        copy = {
            table: index_by_key(read_records(self._copy_file(table, details["consistent_point"])), key_columns)
            for table, key_columns in details["primary_keys"].items()
        }
        apply_changes(copy, unique_in_order(self.read_changes()), details["primary_keys"])
        return copy

    def _copy_file(self, table_name: str, consistent_point: int) -> Path:
        return self.copy_directory / f"table={table_name}" / f"{consistent_point:016X}.jsonl"
