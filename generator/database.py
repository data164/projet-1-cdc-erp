"""Connection settings and read-only helpers."""

import hashlib
import os
from pathlib import Path

import psycopg2

from generator.erps import Erp

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def read_settings() -> dict[str, str]:
    """Read .env. Real environment variables win, which is what the CI uses."""
    settings = {}
    env_file = PROJECT_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8-sig").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                name, value = line.split("=", 1)
                settings[name.strip()] = value.strip()
    return {**settings, **os.environ}


def connect(erp: Erp, database: str | None = None, prefix: str = "POSTGRES", **options):
    """Connect as the owner of the ERP by default, or as the CDC reader with prefix="CDC"."""
    settings = read_settings()
    return psycopg2.connect(
        host=settings.get(erp.port_variable.replace("PORT", "HOST"), "127.0.0.1"),
        port=settings[erp.port_variable],
        user=settings[f"{prefix}_USER"],
        password=settings[f"{prefix}_PASSWORD"],
        dbname=database or erp.name,
        connect_timeout=5,
        **options,
    )


def fingerprint(erp: Erp, connection) -> str:
    """Hash the content of the four tables, to compare two runs.

    Timestamp columns are left out: they hold real clock times, different at every run.
    """
    digest = hashlib.sha256()
    with connection, connection.cursor() as cursor:
        for table in erp.tables:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
                "AND table_name = %s AND data_type <> 'timestamp with time zone' ORDER BY ordinal_position",
                (table.name,),
            )
            columns = ", ".join(name for (name,) in cursor)
            cursor.execute(f"SELECT ROW({columns})::text FROM {table.name}")
            for row in sorted(row for (row,) in cursor):
                digest.update(f"{table.name}{row}\n".encode())
    return digest.hexdigest()


def count_rows(erp: Erp, connection) -> dict[str, int]:
    counts = {}
    with connection, connection.cursor() as cursor:
        for table in erp.tables:
            cursor.execute(f"SELECT count(*) FROM {table.name}")
            counts[table.name] = cursor.fetchone()[0]
    return counts
