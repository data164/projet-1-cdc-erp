"""CDC reader: follows the journal (WAL) of one ERP and writes every change to the raw files.

Order of the steps, which is what makes it safe:
1. create the slot (a bookmark in the journal), which also gives a snapshot of that exact moment;
2. copy the tables as they were in that snapshot;
3. read the journal from the bookmark;
4. write the changes to disk, and only THEN confirm them to PostgreSQL.
A crash between "write" and "confirm" gives a duplicate, never a hole.
"""

import json
import os
import select
import time
from contextlib import closing
from datetime import datetime, timezone
from threading import Event

from psycopg2 import OperationalError, sql
from psycopg2.errors import ObjectInUse
from psycopg2.extensions import ISOLATION_LEVEL_REPEATABLE_READ
from psycopg2.extras import LogicalReplicationConnection

from cdc.lake import CdcLake
from common.rows import primary_key, read_rows
from generator.database import connect, read_settings
from generator.erps import Erp

MAX_CHANGES_PER_FILE = 1000
MAX_SECONDS_BEFORE_WRITE = float(os.environ.get("CDC_SECONDS_PER_FILE", 1))
IDLE_CONFIRM_SECONDS = 1.0
SLOT_RELEASE_TIMEOUT = 90  # after a brutal stop, PostgreSQL may need some time to free the slot

ACTIONS = {"I": "insert", "U": "update", "D": "delete", "T": "truncate"}


def lsn_to_int(lsn: str) -> int:
    """'0/B2BC3A0' is two hexadecimal numbers. As one integer, positions can be sorted."""
    high, low = lsn.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def slot_name(database: str) -> str:
    return f"cdc_{database}"


def ensure_reader_role(erp: Erp, database: str | None = None) -> None:
    """Create the account of the reader (replication and SELECT only), if it does not work yet."""
    settings = read_settings()
    role = sql.Identifier(settings["CDC_USER"])
    try:
        connect(erp, database, prefix="CDC").close()
        can_log_in = True
    except OperationalError:
        can_log_in = False
    with closing(connect(erp, database)) as connection, connection, connection.cursor() as cursor:
        if not can_log_in:
            cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (settings["CDC_USER"],))
            if cursor.fetchone() is None:
                cursor.execute(sql.SQL("CREATE ROLE {}").format(role))
            cursor.execute(
                sql.SQL("ALTER ROLE {} LOGIN REPLICATION PASSWORD %s").format(role), (settings["CDC_PASSWORD"],)
            )
        for table in erp.tables:
            cursor.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(sql.Identifier(table.name), role))


class CdcReader:
    def __init__(self, erp: Erp, lake: CdcLake, database: str | None = None):
        self.erp = erp
        self.lake = lake
        self.database = database or erp.name
        self.slot = slot_name(self.database)
        # Received, not written yet
        self.pending: list[dict] = []  # changes of finished transactions
        self.pending_since = 0.0
        self.pending_end = 0  # position just after the last finished transaction
        self.transaction: dict | None = None  # the "begin" message of the current transaction
        self.transaction_changes: list[dict] = []

    def run(self, stop: Event) -> None:
        with closing(self._connect(connection_factory=LogicalReplicationConnection)) as replication:
            with replication.cursor() as cursor:
                if self._needs_initial_copy():
                    self._make_initial_copy(cursor)
                self._start(cursor)
                self._follow(cursor, stop)

    def _connect(self, **options):
        return connect(self.erp, self.database, prefix="CDC", **options)

    # ---------- Initial copy ----------

    def _needs_initial_copy(self) -> bool:
        """Yes the first time, and also if PostgreSQL dropped a part of the journal we never read."""
        with closing(self._connect()) as connection, connection, connection.cursor() as cursor:
            cursor.execute("SELECT wal_status FROM pg_replication_slots WHERE slot_name = %s", (self.slot,))
            slot = cursor.fetchone()
        return self.lake.initial_copy() is None or slot is None or slot[0] == "lost"

    def _make_initial_copy(self, replication_cursor) -> None:
        with closing(self._connect()) as connection, connection, connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (self.slot,))
            slot_exists = cursor.fetchone() is not None
        if slot_exists:
            self._wait_for_slot(lambda: replication_cursor.drop_replication_slot(self.slot))
        replication_cursor.execute(f"CREATE_REPLICATION_SLOT {self.slot} LOGICAL wal2json (SNAPSHOT 'export')")
        _, consistent_point, snapshot_name, _ = replication_cursor.fetchone()

        # The snapshot only lives while the replication connection stays open and does nothing else
        with closing(self._connect()) as connection:
            connection.set_session(isolation_level=ISOLATION_LEVEL_REPEATABLE_READ, readonly=True)
            with connection, connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_name,))
                rows = {table.name: read_rows(cursor, table) for table in self.erp.tables}
                primary_keys = {table.name: primary_key(cursor, table) for table in self.erp.tables}
                cursor.execute("SELECT pg_current_snapshot()::text")
                snapshot = cursor.fetchone()[0]
        self.lake.write_initial_copy(
            {"consistent_point": lsn_to_int(consistent_point), "snapshot": snapshot, "primary_keys": primary_keys},
            rows,
        )

    # ---------- Continuous reading ----------

    def _start(self, cursor) -> None:
        options = {
            "format-version": "2",  # one message per change, instead of one big message per transaction
            "include-xids": "1",
            "include-lsn": "1",
            "include-timestamp": "1",
            "add-tables": ",".join(f"public.{table.name}" for table in self.erp.tables),
        }
        self._wait_for_slot(lambda: cursor.start_replication(slot_name=self.slot, decode=True, options=options))

    @staticmethod
    def _wait_for_slot(action) -> None:
        deadline = time.monotonic() + SLOT_RELEASE_TIMEOUT
        while True:
            try:
                return action()
            except ObjectInUse:  # PostgreSQL has not noticed yet that the previous reader is dead
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)

    def _follow(self, cursor, stop: Event) -> None:
        last_idle_confirm = 0.0
        while not stop.is_set():
            message = cursor.read_message()
            if message is not None:
                # Numbers stay text, exactly as PostgreSQL wrote them: 12.50 must not become 12.5
                self._receive(json.loads(message.payload, parse_float=str, parse_int=str))
            if self._must_write():
                self._write_and_confirm(cursor)
            if message is None:
                nothing_waiting = not self.pending and self.transaction is None
                if nothing_waiting and time.monotonic() - last_idle_confirm > IDLE_CONFIRM_SECONDS:
                    # Nothing to write: move the bookmark anyway, so the journal does not grow for nothing
                    cursor.send_feedback(flush_lsn=cursor.wal_end, reply=True)
                    last_idle_confirm = time.monotonic()
                select.select([cursor], [], [], 0.1)
        if self.pending:
            self._write_and_confirm(cursor)

    def _receive(self, message: dict) -> None:
        action = message["action"]
        if action == "B":
            self.transaction, self.transaction_changes = message, []
        elif action == "C":
            if self.transaction_changes and not self.pending:
                self.pending_since = time.monotonic()
            self.pending += self.transaction_changes
            self.pending_end = lsn_to_int(message["nextlsn"])
            self.transaction = None
        elif action in ACTIONS:
            row = {column["name"]: column["value"] for column in message.get("columns", [])}
            identity = {column["name"]: column["value"] for column in message.get("identity", [])}
            self.transaction_changes.append({
                "source": self.erp.name,
                "commit_lsn": lsn_to_int(self.transaction["lsn"]),
                "seq": len(self.transaction_changes) + 1,
                "transaction_id": message["xid"],
                "committed_at": message["timestamp"],
                "received_at": datetime.now(timezone.utc).isoformat(),
                "table": message["table"],
                "action": ACTIONS[action],
                "key": identity or row,  # an insert has no previous identity: its key is in the row
                "row": row or None,
            })

    def _must_write(self) -> bool:
        """Only finished transactions are written: a transaction is never cut in two."""
        return bool(self.pending) and (
            len(self.pending) >= MAX_CHANGES_PER_FILE
            or time.monotonic() - self.pending_since >= MAX_SECONDS_BEFORE_WRITE
        )

    def _write_and_confirm(self, cursor) -> None:
        self._write()
        cursor.send_feedback(flush_lsn=self.pending_end, force=True)
        self.pending = []

    def _write(self) -> None:
        self.lake.write_changes(self.pending)


def wait_until_caught_up(connection, slot: str, timeout: float = 60) -> None:
    """Wait until the reader has confirmed everything written in the journal so far."""
    with connection, connection.cursor() as cursor:
        cursor.execute("SELECT pg_current_wal_lsn()")
        target = cursor.fetchone()[0]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s", (target, slot)
            )
            row = cursor.fetchone()
        if row and row[0]:
            return
        time.sleep(0.2)
    raise TimeoutError(f"{slot}: the reader did not catch up in {timeout} s")
