"""Temporary databases on the real PostgreSQL servers. The ERPs themselves are not touched."""

import uuid
from contextlib import closing

import pytest

from generator.database import PROJECT_ROOT, connect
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
