"""Tests on real PostgreSQL servers, in temporary databases. The ERPs themselves are not touched."""

import json
import uuid
from contextlib import closing
from threading import Event

import pytest

from generator.database import PROJECT_ROOT, connect, count_rows, fingerprint
from generator.erps import ERPS
from generator.register import Register
from generator.simulator import Simulator


def admin(erp, statement):
    with closing(connect(erp)) as connection:
        connection.autocommit = True  # CREATE/DROP DATABASE cannot run inside a transaction
        with connection.cursor() as cursor:
            cursor.execute(statement)


@pytest.fixture(params=ERPS.values(), ids=ERPS.keys())
def erp(request):
    return request.param


@pytest.fixture
def new_simulator(erp, tmp_path):
    """Factory: each call gives a simulator on its own new empty database."""
    created = []

    def create():
        name = f"test_{uuid.uuid4().hex[:12]}"
        admin(erp, f"CREATE DATABASE {name}")
        connection = connect(erp, name)
        created.append((name, connection))
        with connection, connection.cursor() as cursor:
            cursor.execute((PROJECT_ROOT / "sql" / erp.name / "schema.sql").read_text(encoding="utf-8"))
        return Simulator(erp, connection, Register(tmp_path / name, erp.name))

    yield create
    for name, connection in created:
        connection.close()
        admin(erp, f"DROP DATABASE {name}")


def records(simulator):
    return [json.loads(line) for line in simulator.register.path.read_text(encoding="utf-8").splitlines()]


def query(simulator, sql, parameters=()):
    with simulator.connection, simulator.connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetchall()


def test_same_seed_gives_same_data_even_after_a_restart(erp, new_simulator):
    in_one_go, restarted = new_simulator(), new_simulator()
    for simulator in (in_one_go, restarted):
        simulator.load(seed=42, customer_count=20, order_count=100)
    in_one_go.run(200, 0, Event())
    restarted.run(80, 0, Event())
    fresh = Simulator(erp, restarted.connection, restarted.register)  # nothing left in memory
    fresh.run(120, 0, Event())
    assert fingerprint(erp, in_one_go.connection) == fingerprint(erp, restarted.connection)
    assert {r["operation"] for r in records(restarted)} == {"initial_load", "insert", "update", "delete", "bulk_update"}


def test_different_seed_gives_different_data(erp, new_simulator):
    first, second = new_simulator(), new_simulator()
    first.load(seed=1, customer_count=5, order_count=20)
    second.load(seed=2, customer_count=5, order_count=20)
    assert fingerprint(erp, first.connection) != fingerprint(erp, second.connection)


def test_only_bulk_update_and_delete_are_invisible_to_the_batch(erp, new_simulator):
    """The core of the project: check what a 'modified since' query can and cannot see."""
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=20, order_count=100)
    simulator.run(0, 0, Event())
    seen = set()
    initial_load = records(simulator)[0]
    # One round trip: rows modified since the last check, and the time of this check
    changed = " + ".join(f"(SELECT count(*) FROM {t.name} WHERE {t.modified_at} > %s)" for t in erp.tables)
    before = query(simulator, "SELECT clock_timestamp()")[0][0]
    for op_no in range(1, 151):
        simulator._apply(initial_load, op_no)
        visible, before = query(simulator, f"SELECT {changed}, clock_timestamp()", (before,) * 4)[0]
        operation = records(simulator)[-1]["operation"]
        seen.add(operation)
        assert (visible > 0) == (operation in ("insert", "update")), operation
    assert seen == {"insert", "update", "delete", "bulk_update"}


def test_register_drops_an_operation_that_was_never_committed(erp, new_simulator):
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=5, order_count=20)
    simulator.run(10, 0, Event())
    before = count_rows(erp, simulator.connection)
    # Crash between the register and the commit: the line is written, the transaction is lost
    with simulator.connection.cursor() as cursor:
        cursor.execute(f"DELETE FROM {erp.orders.name}")
        simulator._log(cursor, 11, "delete", {})
    simulator.connection.rollback()
    assert simulator.register.recover(simulator.connection)[1] == 10
    assert len(records(simulator)) == 11  # initial load + 10 operations
    assert count_rows(erp, simulator.connection) == before


def test_register_drops_a_half_written_line(new_simulator):
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=5, order_count=20)
    with simulator.register.path.open("a", encoding="utf-8") as file:
        file.write('{"op_no": 1, "opera')
    assert simulator.register.recover(simulator.connection)[1] == 0


def test_load_refuses_a_filled_erp(new_simulator):
    simulator = new_simulator()
    simulator.load(seed=42, customer_count=5, order_count=20)
    with pytest.raises(SystemExit, match="already filled"):
        simulator.load(seed=42, customer_count=5, order_count=20)
