import random
from collections import Counter
from datetime import date
from decimal import Decimal

from generator.erps import ERP_DE, ERP_FR, ERP_US
from generator.operations import choose_operation, make_order, make_rng, next_status


def test_empty_erp_can_only_insert():
    rng = random.Random(1)
    assert {choose_operation(rng, False, False) for _ in range(200)} == {"insert"}


def test_no_update_when_every_order_is_closed():
    rng = random.Random(1)
    assert {choose_operation(rng, True, False) for _ in range(500)} == {"insert", "delete"}


def test_operation_proportions():
    rng = random.Random(42)
    counts = Counter(choose_operation(rng, True, True) for _ in range(10_000))
    for operation, percent in {"insert": 50, "update": 35, "delete": 10, "bulk_update": 5}.items():
        assert abs(counts[operation] / 100 - percent) < 2


def test_same_seed_same_order_and_different_seed_different_order():
    day = date(2027, 1, 15)
    assert make_order(make_rng(42, "erp_fr", 7), day) == make_order(make_rng(42, "erp_fr", 7), day)
    assert make_order(make_rng(42, "erp_fr", 7), day) != make_order(make_rng(43, "erp_fr", 7), day)


def test_shipped_order_is_delivered():
    assert next_status(random.Random(1), "shipped") == "delivered"


def test_each_erp_writes_the_same_values_differently():
    day, price = date(2027, 1, 15), Decimal("12.50")
    assert [erp.format_date(day) for erp in (ERP_FR, ERP_DE, ERP_US)] == ["15/01/2027", "2027-01-15", "01/15/2027"]
    assert [erp.format_price(price) for erp in (ERP_FR, ERP_DE, ERP_US)] == ["12.50", "12,50", "13.50"]
