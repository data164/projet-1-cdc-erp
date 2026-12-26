from contextlib import closing
from threading import Event

import pytest

from batch.extract import BatchLake
from batch.loss import batch_loss
from generator.database import connect
from measure.loss import is_visible


@pytest.fixture
def erp_with_copy(erp, new_simulator, tmp_path):
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=10, order_count=60)
    lake = BatchLake(tmp_path / "lake", erp)
    lake.extract(simulator.connection, "full")
    return simulator, lake


def loss_of(simulator, lake):
    return batch_loss(lake, simulator.connection, simulator.register)


class Script:
    """Run chosen operations, with the same register as the generator."""

    def __init__(self, simulator):
        self.simulator, self.erp, self.op_no = simulator, simulator.erp, 0

    def execute(self, operation, sql, keys, parameters):
        self.op_no += 1
        with self.simulator.connection as connection, connection.cursor() as cursor:
            cursor.execute(sql, parameters)
            self.simulator._log(cursor, self.op_no, operation, {"keys": keys})

    def delete(self, key):
        self.execute("delete", f"DELETE FROM {self.erp.orders.name} WHERE {self.erp.orders.key} = %s", [key], (key,))

    def set_status(self, key, status, bulk):
        date = "" if bulk else f", {self.erp.orders.modified_at} = now()"
        self.execute(
            "bulk_update" if bulk else "update",
            f"UPDATE {self.erp.orders.name} SET {self.erp.order_status} = %s{date} WHERE {self.erp.orders.key} = %s",
            [key], (self.erp.statuses[status], key),
        )


def orders_with_status(simulator, status, count):
    simulator._read_state()
    return sorted(key for key, value in simulator.orders.items() if value == status)[:count]


def test_no_loss_right_after_the_full_copy(erp_with_copy):
    loss = loss_of(*erp_with_copy)
    assert loss.source_rows > 60 and loss.wrong_total == 0 and loss.lost_changes == 0


def test_each_cause_is_counted_exactly(erp_with_copy):
    simulator, lake = erp_with_copy
    script, erp = Script(simulator), simulator.erp
    deleted, bulk, updated, bulk_then_updated = orders_with_status(simulator, "open", 4)
    with simulator.connection as connection, connection.cursor() as cursor:
        cursor.execute(f"SELECT count(*) FROM {erp.lines.name} WHERE {erp.line_order} = %s", (deleted,))
        line_count = cursor.fetchone()[0]
    script.delete(deleted)
    script.set_status(bulk, "delivered", bulk=True)
    script.set_status(updated, "shipped", bulk=False)
    script.set_status(bulk_then_updated, "shipped", bulk=True)
    script.set_status(bulk_then_updated, "delivered", bulk=False)
    lake.extract(simulator.connection, "incremental")

    loss = loss_of(simulator, lake)
    assert dict(loss.wrong_rows) == {
        (erp.orders.name, "extra", "delete"): 1,
        (erp.lines.name, "extra", "delete"): line_count,
        (erp.orders.name, "different", "bulk_update"): 1,
    }
    assert loss.ghost_orders == [deleted] and loss.stale_orders == [bulk]
    assert loss.bulk_updated_but_correct == 1


def test_a_change_not_in_the_register_is_unexplained(erp_with_copy):
    simulator, lake = erp_with_copy
    erp = simulator.erp
    with simulator.connection as connection, connection.cursor() as cursor:
        cursor.execute(f"UPDATE {erp.customers.name} SET {erp.city} = 'Nowhere'")
    loss = loss_of(simulator, lake)
    assert loss.wrong_by_cause("unexplained") == loss.wrong_total == 10


def test_generator_days_leave_nothing_unexplained(erp_with_copy):
    simulator, lake = erp_with_copy
    for _ in range(3):
        simulator.run(40, 0, Event())
        lake.extract(simulator.connection, "incremental")
    loss = loss_of(simulator, lake)
    assert loss.wrong_by_cause("delete") > 0 and loss.wrong_by_cause("bulk_update") > 0
    assert loss.wrong_by_cause("unexplained") == 0
    assert len(loss.ghost_orders) + loss.deleted_never_copied == loss.changes["delete"]


def test_unfinished_extraction_is_ignored(erp_with_copy):
    """Crash before the manifest line: the next extraction covers the same period again."""
    simulator, lake = erp_with_copy
    Script(simulator).set_status(orders_with_status(simulator, "open", 1)[0], "shipped", bulk=False)
    manifest = lake.manifest.read_bytes()
    lake.extract(simulator.connection, "incremental")
    lake.manifest.write_bytes(manifest)
    assert loss_of(simulator, lake).wrong_total == 1
    lake.extract(simulator.connection, "incremental")
    assert loss_of(simulator, lake).wrong_total == 0


def test_transaction_open_during_the_extraction_is_lost(erp_with_copy):
    """Third weakness of the batch: now() is the START of the transaction, not its commit."""
    simulator, lake = erp_with_copy
    erp, key = simulator.erp, orders_with_status(simulator, "open", 1)[0]
    with closing(connect(erp, simulator.connection.info.dbname)) as slow, slow.cursor() as cursor:
        cursor.execute(
            f"UPDATE {erp.orders.name} SET {erp.order_status} = %s, {erp.orders.modified_at} = now() "
            f"WHERE {erp.orders.key} = %s", (erp.statuses["shipped"], key),
        )
        lake.extract(simulator.connection, "incremental")
        slow.commit()
    lake.extract(simulator.connection, "incremental")
    assert loss_of(simulator, lake).wrong_total == 1


def test_is_visible():
    snapshot = "100:105:101,103"
    assert [is_visible(xid, snapshot) for xid in (99, 100, 101, 102, 103, 104, 105)] == [
        True, True, False, True, False, True, False,
    ]
