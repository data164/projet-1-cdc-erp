import pytest

from quality.checks import run_checks
from unify.session import create_session

LIMITS = {"max_rejected_orders_percent": 1.0, "max_order_drop_percent": 10.0}


@pytest.fixture(scope="module")
def spark():
    return create_session()


def failed(spark, orders=100, lines=None, rejected=(), published=100):
    order_table = spark.createDataFrame([(f"O{i}", "erp_fr") for i in range(orders)], "order_id string, source string")
    line_table = spark.createDataFrame(lines or [("L1", "O1")], "line_id string, order_id string")
    rejects = spark.createDataFrame(
        [("erp_fr", "orders", key, corrected) for key, corrected in rejected],
        "source string, entity string, source_key string, corrected_later boolean")
    facts = spark.createDataFrame([(f"O{i}", "erp_fr") for i in range(published)], "order_id string, source string")
    checks = run_checks({"orders": order_table, "order_lines": line_table}, rejects, facts, LIMITS)
    return [check.name for check in checks if not check.passed]


def test_healthy_data_passes(spark):
    assert failed(spark, rejected=[("X", False)]) == []  # 1 order out of 100: exactly the limit


def test_too_many_rejected_orders_block(spark):
    assert failed(spark, rejected=[("X", False), ("Y", False)]) == ["erp_fr: at most 1.0 % of rejected orders"]


def test_repaired_orders_do_not_block(spark):
    assert failed(spark, rejected=[(f"X{i}", True) for i in range(50)]) == []


def test_a_sudden_drop_blocks(spark):
    assert failed(spark, orders=89) == ["erp_fr: orders drop by at most 10.0 %"]


def test_duplicates_and_lines_without_order_block(spark):
    assert failed(spark, lines=[("L1", "O1"), ("L1", "MISSING")]) == ["line_id is unique", "every line has its order"]
