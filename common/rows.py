"""Read the rows of an ERP table. Shared by the batch, the CDC and the measure of the loss."""

from generator.erps import Table

Row = dict[str, str | None]
Rows = dict[tuple[str, ...], Row]  # primary key -> row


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
