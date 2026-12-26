"""Warn BEFORE PostgreSQL drops the journal, while there is still time to act."""

from contextlib import closing

from cdc.reader import slot_name
from generator.database import connect
from generator.erps import Erp

MIN_ROOM_LEFT_MB = 300  # out of 1 GB


def slot_problems(name: str, slot: tuple | None) -> list[str]:
    """slot: (active, wal_status, room left in MB), as read in pg_replication_slots."""
    if slot is None:
        return [f"{name}: no slot, the reader has never started"]
    active, wal_status, room_left = slot
    problems = []
    if not active:
        problems.append(f"{name}: the CDC reader is stopped, the figures would be out of date")
    if wal_status == "lost":
        problems.append(f"{name}: journal lost, the reader must make a new initial copy")
    elif room_left is not None and room_left < MIN_ROOM_LEFT_MB:
        problems.append(f"{name}: only {room_left} MB left before PostgreSQL drops the journal")
    return problems


def journal_problems(erp: Erp) -> list[str]:
    with closing(connect(erp, prefix="CDC")) as connection, connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT active, wal_status, safe_wal_size / 1024 / 1024 FROM pg_replication_slots WHERE slot_name = %s",
            (slot_name(erp.name),),
        )
        return slot_problems(erp.name, cursor.fetchone())
