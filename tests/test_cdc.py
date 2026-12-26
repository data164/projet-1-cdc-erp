import threading
from contextlib import closing
from threading import Event

import pytest

from cdc.lake import CdcLake, apply_changes, unique_in_order
from cdc.loss import cdc_loss, check_delivery
from cdc.reader import CdcReader, ensure_reader_role, lsn_to_int, slot_name, wait_until_caught_up
from generator.database import connect

# ---------- Without a database ----------


def change(lsn, seq, action, key, row=None):
    return {"commit_lsn": lsn, "seq": seq, "action": action, "table": "t", "key": {"id": key}, "row": row}


def test_lsn_order_is_numeric():
    assert lsn_to_int("0/FF") < lsn_to_int("0/1C18D80") < lsn_to_int("1/0")


def test_changes_received_twice_and_out_of_order():
    created = change(10, 1, "insert", "A", {"id": "A", "status": "open"})
    shipped = change(20, 1, "update", "A", {"id": "A", "status": "shipped"})
    deleted = change(20, 2, "delete", "B")
    copy = {"t": {("B",): {"id": "B", "status": "open"}}}
    apply_changes(copy, unique_in_order([shipped, deleted, created, shipped, created]), {"t": ["id"]})
    assert copy == {"t": {("A",): {"id": "A", "status": "shipped"}}}


def test_primary_key_change_and_truncate():
    copy = {"t": {("A",): {"id": "A", "status": "open"}}}
    apply_changes(copy, [change(10, 1, "update", "A", {"id": "Z"})], {"t": ["id"]})
    assert copy == {"t": {("Z",): {"id": "Z", "status": "open"}}}
    apply_changes(copy, [change(20, 1, "truncate", None)], {"t": ["id"]})
    assert copy == {"t": {}}


# ---------- With real PostgreSQL servers ----------


class Crash(Exception):
    pass


class CrashBeforeConfirm(CdcReader):
    def _write(self):
        super()._write()
        raise Crash


class Setup:
    def __init__(self, simulator, directory):
        self.simulator, self.erp, self.connection = simulator, simulator.erp, simulator.connection
        self.database = self.connection.info.dbname
        self.slot = slot_name(self.database)
        self.lake = CdcLake(directory, self.erp)
        self.stop, self.thread, self.error = None, None, None

    def reader(self, reader_class=CdcReader):
        return reader_class(self.erp, self.lake, self.database)

    def start(self, reader=None):
        self.stop, self.error = Event(), None
        reader = reader or self.reader()

        def target():
            try:
                reader.run(self.stop)
            except Exception as error:
                self.error = error

        self.thread = threading.Thread(target=target)
        self.thread.start()

    def finish(self):
        """Wait for the reader to catch up, then stop it."""
        try:
            wait_until_caught_up(self.connection, self.slot, timeout=30)
        finally:
            self.stop.set()
            self.thread.join()
        assert self.error is None

    def operations(self, count):
        self.simulator.run(count, 0, Event())

    def drop_slot(self):
        def drop():
            with self.connection, self.connection.cursor() as cursor:
                cursor.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", (self.slot,)
                )

        CdcReader._wait_for_slot(drop)  # PostgreSQL frees the slot a moment after the reader leaves

    def assert_perfect(self):
        loss = cdc_loss(self.lake, self.connection, self.simulator.register)
        delivery = check_delivery(self.lake, self.simulator.register)
        assert loss.source_rows > 0 and loss.wrong_total == 0
        assert delivery.exactly_once == delivery.operations and delivery.unknown_transactions == 0
        return loss, delivery


@pytest.fixture
def cdc(new_simulator, tmp_path):
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=10, order_count=60)
    ensure_reader_role(simulator.erp, simulator.connection.info.dbname)
    setup = Setup(simulator, tmp_path / "raw_cdc")
    yield setup
    if setup.stop:
        setup.stop.set()
        setup.thread.join()
    setup.drop_slot()


def test_no_loss_with_a_stop_in_the_middle(cdc):
    cdc.start()
    wait_until_caught_up(cdc.connection, cdc.slot)  # initial copy done: every operation goes through the journal
    cdc.operations(40)
    cdc.finish()
    cdc.operations(40)  # nobody is reading: PostgreSQL keeps the journal
    cdc.start()
    cdc.finish()
    loss, delivery = cdc.assert_perfect()
    assert delivery.operations == 80 and delivery.duplicates == 0
    assert loss.changes["delete"] > 0 and loss.changes["bulk_update"] > 0


def test_crash_between_write_and_confirm_gives_duplicates_but_a_correct_result(cdc):
    cdc.start()
    cdc.finish()
    cdc.start(cdc.reader(CrashBeforeConfirm))
    cdc.operations(20)
    cdc.thread.join(timeout=30)
    assert isinstance(cdc.error, Crash)
    cdc.operations(20)
    cdc.start()
    cdc.finish()
    _, delivery = cdc.assert_perfect()
    assert delivery.duplicates > 0 and delivery.operations == 40


def test_changes_during_the_initial_copy_are_neither_lost_nor_doubled(cdc):
    reader = cdc.reader()
    connect_once = reader._connect

    def connect_after_changes(**options):
        # Called to read the tables, once the slot exists: the ERP keeps working at that moment
        with cdc.connection, cdc.connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", (cdc.slot,))
            slot_exists = cursor.fetchone()[0] == 1
        if slot_exists and not cdc.simulator.register.records()[1:]:
            cdc.operations(30)
        return connect_once(**options)

    reader._connect = connect_after_changes
    cdc.start(reader)
    while cdc.lake.initial_copy() is None and cdc.thread.is_alive():
        cdc.thread.join(timeout=0.1)
    cdc.finish()
    _, delivery = cdc.assert_perfect()
    assert delivery.operations == 30


def test_a_missing_slot_triggers_a_new_initial_copy(cdc):
    cdc.start()
    cdc.operations(10)
    cdc.finish()
    cdc.drop_slot()
    cdc.operations(30)  # these deletes are in no journal we can still read
    cdc.start()
    cdc.finish()
    cdc.assert_perfect()


def test_transaction_open_during_the_start_is_not_lost(cdc):
    """The case that the batch loses: the change is committed after the reader has moved on."""
    cdc.start()
    cdc.finish()
    erp = cdc.erp
    cdc.simulator._read_state()
    key = sorted(cdc.simulator.orders)[0]
    with closing(connect(erp, cdc.database)) as slow, slow.cursor() as cursor:
        cursor.execute(f"DELETE FROM {erp.orders.name} WHERE {erp.orders.key} = %s", (key,))
        cdc.start()
        wait_until_caught_up(cdc.connection, cdc.slot, timeout=30)
        slow.commit()
    cdc.finish()
    assert (key,) not in cdc.lake.rebuild_copy()[erp.orders.name]
    assert cdc_loss(cdc.lake, cdc.connection, cdc.simulator.register).wrong_total == 0


def test_the_reader_account_cannot_change_the_erp(cdc):
    from psycopg2.errors import InsufficientPrivilege

    with closing(connect(cdc.erp, cdc.database, prefix="CDC")) as connection, connection.cursor() as cursor:
        with pytest.raises(InsufficientPrivilege):
            cursor.execute(f"DELETE FROM {cdc.erp.orders.name}")
