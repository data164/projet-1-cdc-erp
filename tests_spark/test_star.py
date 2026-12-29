from datetime import date
from decimal import Decimal

import pytest

from pyspark.sql.types import StructType

from analytics.star import build_star, check_star
from cloud.tables import ANALYTICS
from unify.config import load_config
from unify.session import create_session

CONFIG = load_config()


@pytest.fixture(scope="module")
def spark():
    return create_session()


def unified_tables(spark, line_product="PRD-001"):
    money = Decimal
    return {
        "customers": spark.createDataFrame(
            [("erp_fr:C1", "Alba", "Lille", "FR", "erp_fr"), ("erp_us:C2", "Nova", "Boston", "US", "erp_us")],
            "customer_id string, name string, city string, country string, source string"),
        "products": spark.createDataFrame(
            [("PRD-001", "Disjoncteur", "protection", "erp_fr"), ("PRD-001", "Circuit breaker", "protection", "erp_us")],
            "product_id string, name string, family string, source string"),
        "orders": spark.createDataFrame(
            [("O1", "erp_fr:C1", date(2026, 12, 31), "open"), ("O2", "erp_us:C2", date(2027, 1, 1), "cancelled")],
            "order_id string, customer_id string, order_date date, status string"),
        "order_lines": spark.createDataFrame(
            [("O1/1", "O1", line_product, 2, money("10.00"), money("10.00"), money("20.00"), "EUR", "erp_fr"),
             ("O2/1", "O2", "PRD-001", 1, money("10.80"), money("10.00"), money("10.00"), "USD", "erp_us")],
            "line_id string, order_id string, product_id string, quantity int, unit_price decimal(12,2), "
            "unit_price_eur decimal(12,2), amount_eur decimal(14,2), currency string, source string"),
    }


def test_star_schema(spark):
    unified = unified_tables(spark)
    star = build_star(spark, unified, CONFIG)
    assert check_star(star, unified) == []
    facts = {row["line_id"]: row for row in star["fact_order_lines"].collect()}
    assert (facts["O1/1"]["date_key"], facts["O1/1"]["sales_eur"]) == (20261231, Decimal("20.00"))
    assert (facts["O2/1"]["amount_eur"], facts["O2/1"]["sales_eur"]) == (Decimal("10.00"), Decimal("0.00"))
    assert [row["product_name"] for row in star["dim_product"].collect()] == ["Disjoncteur"]
    assert {row["country_name"] for row in star["dim_customer"].collect()} == {"France", "États-Unis"}
    dates = star["dim_date"].orderBy("date").collect()
    assert (len(dates), dates[0]["date_key"], dates[-1]["date_key"]) == (730, 20260101, 20271231)


def test_athena_declares_the_columns_that_spark_writes(spark):
    star = build_star(spark, unified_tables(spark), CONFIG)
    assert {name: table.dtypes for name, table in star.items()} == {
        name: [(field.name, field.dataType.simpleString()) for field in StructType.fromDDL(columns)]
        for name, columns in ANALYTICS.items()}


def test_a_line_without_its_product_blocks_the_publication(spark):
    unified = unified_tables(spark, line_product="PRD-999")
    assert check_star(build_star(spark, unified, CONFIG), unified) == ["fact_order_lines: 1 rows without dim_product"]


def test_a_duplicated_customer_blocks_the_publication(spark):
    unified = unified_tables(spark)
    unified["customers"] = unified["customers"].union(unified["customers"].limit(1))
    problems = check_star(build_star(spark, unified, CONFIG), unified)
    assert problems == ["dim_customer: 3 rows but 2 different customer_id"]
