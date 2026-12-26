from decimal import Decimal

from measure.sales import OrderValue, compare_sales, order_values
from unify.config import load_config

CONFIG = load_config()


def value(status, amount):
    return OrderValue(status, Decimal(amount))


def test_order_value_in_euros():
    rows = {
        "sales_orders": {("A",): {"order_id": "A", "status": "open", "currency": "USD"}},
        "order_lines": {("1",): {"line_id": "1", "order_id": "A", "qty": "10", "unit_price": "13.50"},
                        ("2",): {"line_id": "2", "order_id": "A", "qty": "3", "unit_price": "1.00"}},
    }
    values = order_values(rows, CONFIG["sources"]["erp_us"], CONFIG["exchange_rates"]["units_per_eur"])
    assert values == {"A": value("open", "127.79")}  # 10 x 12.50 + 3 x 0.93


def test_each_cause_changes_the_right_measure():
    truth = {"KEPT": value("open", "100"), "CLOSED": value("delivered", "40")}
    copy = {"KEPT": value("open", "100"), "CLOSED": value("shipped", "40"),
            "GHOST": value("open", "7"), "CANCELLED_GHOST": value("cancelled", "9")}
    errors = compare_sales(truth, copy)
    assert {name: (e.truth, e.total, e.causes["deleted"], e.causes["status"], e.causes["other"]) for name, e in errors.items()} == {
        "sales": (140, 7, 7, 0, 0), "delivered": (40, -40, 0, -40, 0), "to_deliver": (100, 47, 7, 40, 0),
    }
