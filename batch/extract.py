"""Classic batch extraction, based on the modification date.

full:        copy every row of the four tables.
incremental: copy only the rows whose modification date is after the previous extraction.

Rows are written as they are in the ERP (every value as text), in a local folder laid out like S3:
    data/lake/raw_batch/source=erp_fr/table=commandes/extraction_date=2027-01-04/<id>.jsonl
"""

import json
from dataclasses import dataclass
from pathlib import Path

from psycopg2.extensions import ISOLATION_LEVEL_REPEATABLE_READ

from generator.erps import Erp, Table

Row = dict[str, str | None]
Rows = dict[tuple[str, ...], Row]  # primary key -> row


@dataclass(frozen=True)
class Extraction:
    id: str
    kind: str  # "full" or "incremental"
    watermark: str  # ERP time of this extraction: the next one starts from here
    snapshot: str  # which transactions this extraction could see
    row_counts: dict[str, int]


def primary_key(cursor, table: Table) -> list[str]:
    cursor.execute(
        "SELECT a.attname FROM pg_index i "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "WHERE i.indrelid = %s::regclass AND i.indisprimary ORDER BY a.attnum",
        (table.name,),
    )
    return [name for (name,) in cursor]


def read_rows(cursor, table: Table, modified_after: str | None = None) -> list[Row]:
    cursor.execute(
        "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass "
        "AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
        (table.name,),
    )
    columns = [name for (name,) in cursor]
    query = f"SELECT {', '.join(f'{column}::text' for column in columns)} FROM {table.name}"
    if modified_after is None:
        cursor.execute(query)
    else:
        cursor.execute(f"{query} WHERE {table.modified_at} > %s", (modified_after,))
    return [dict(zip(columns, values)) for values in cursor]


def index_by_key(rows: list[Row], key_columns: list[str]) -> Rows:
    return {tuple(row[column] for column in key_columns): row for row in rows}


class BatchLake:
    """The files of one ERP. The manifest lists the finished extractions, oldest first."""

    def __init__(self, directory: Path, erp: Erp):
        self.erp = erp
        self.directory = directory / f"source={erp.name}"
        self.manifest = self.directory / "_extractions.jsonl"

    def extractions(self) -> list[Extraction]:
        """The last full copy and the incremental extractions that follow it."""
        if not self.manifest.exists():
            return []
        lines = self.manifest.read_text(encoding="utf-8").splitlines()
        extractions = [Extraction(**json.loads(line)) for line in lines]
        last_full = max(i for i, extraction in enumerate(extractions) if extraction.kind == "full")
        return extractions[last_full:]

    def extract(self, connection, kind: str) -> Extraction:
        previous = self.extractions()
        if kind == "incremental" and not previous:
            raise SystemExit(f"{self.erp.name}: no full copy yet, run 'full' first")
        modified_after = previous[-1].watermark if kind == "incremental" else None

        connection.set_session(isolation_level=ISOLATION_LEVEL_REPEATABLE_READ)
        try:
            # Repeatable read: the four tables are read as they were at one single moment
            with connection, connection.cursor() as cursor:
                cursor.execute("SELECT now()::text, pg_current_snapshot()::text")
                watermark, snapshot = cursor.fetchone()
                rows = {table.name: read_rows(cursor, table, modified_after) for table in self.erp.tables}
        finally:
            connection.set_session(isolation_level="DEFAULT")

        extraction_id = "".join(character for character in watermark[:26] if character.isdigit()) + f"_{kind}"
        for table_name, table_rows in rows.items():
            path = self._file(table_name, extraction_id)
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("w", encoding="utf-8", newline="\n") as file:
                file.writelines(json.dumps(row, ensure_ascii=False) + "\n" for row in table_rows)
        extraction = Extraction(
            extraction_id, kind, watermark, snapshot, {name: len(table_rows) for name, table_rows in rows.items()}
        )
        # Written last: if we crash before this line, the extraction does not count and is done again
        with self.manifest.open("a", encoding="utf-8", newline="\n") as file:
            file.write(json.dumps(vars(extraction)) + "\n")
        return extraction

    def rebuild_copy(self, table: Table, key_columns: list[str]) -> Rows:
        """Replay the files in order: a row seen again replaces the previous version."""
        copy: Rows = {}
        for extraction in self.extractions():
            with self._file(table.name, extraction.id).open(encoding="utf-8") as file:
                copy.update(index_by_key([json.loads(line) for line in file], key_columns))
        return copy

    def _file(self, table_name: str, extraction_id: str) -> Path:
        day = f"{extraction_id[:4]}-{extraction_id[4:6]}-{extraction_id[6:8]}"
        return self.directory / f"table={table_name}" / f"extraction_date={day}" / f"{extraction_id}.jsonl"
