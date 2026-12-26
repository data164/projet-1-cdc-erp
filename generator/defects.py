"""Add a few orders with unusable values, like the ones found in old ERPs.

Each one is written in the register with the name of its defect: it is the reference used to check
that the unification rejects exactly these changes, and nothing else.
"""

from psycopg2.extras import execute_values

from generator.catalog import PRODUCTS
from generator.operations import make_rng, simulated_date
from generator.simulator import Simulator

# (defect, field, wrong value). A "corrected" defect is repaired by a second operation.
DEFECTS = {
    "erp_fr": [
        ("unreadable_date", "date", "31/02/2027"),
        ("unknown_currency", "currency", "FRF"),
        ("negative_price", "price", "-12.50"),
        ("unknown_product", "product", "DJ-TEST-99"),
        ("corrected_date", "date", "00/00/0000"),
    ],
    "erp_de": [
        ("unreadable_price", "price", "12,5O"),  # letter O instead of zero
        ("unknown_currency", "currency", "DEM"),
        ("unknown_product", "product", "4799-099"),
        ("corrected_price", "price", "k.A."),
    ],
    "erp_us": [
        ("unreadable_date", "date", "15/01/2027"),  # European format in the American ERP
        ("unknown_currency", "currency", "???"),
        ("negative_price", "price", "-13.50"),
        ("unknown_product", "product", "TEST-99"),
        ("corrected_date", "date", "02/30/2027"),
    ],
}


def insert_defects(simulator: Simulator) -> dict[str, str]:
    """Return the order key of each defect."""
    initial_load, op_no = simulator.register.recover(simulator.connection)
    simulator._read_state()
    orders = {}
    for defect, field, value in DEFECTS[simulator.erp.name]:
        op_no += 1
        order_key, line_key, good_value = _insert_order(simulator, initial_load, op_no, defect, field, value)
        orders[defect] = order_key
        if defect.startswith("corrected"):
            op_no += 1
            _correct(simulator, op_no, defect, field, order_key, line_key, good_value)
    return orders


def _insert_order(simulator, initial_load, op_no, defect, field, value):
    """An order with two lines. Only one value is wrong."""
    erp = simulator.erp
    rng = make_rng(initial_load["seed"], erp.name, op_no)
    order_key = erp.order_key(rng, initial_load["order_count"] + op_no)
    order = {"date": erp.format_date(simulated_date(op_no)), "currency": erp.currency}
    lines = [
        {"key": erp.line_key(rng, number), "product": product[erp.catalog_index], "price": erp.format_price(product[7])}
        for number, product in enumerate(PRODUCTS[:2], start=1)
    ]
    target = order if field in order else lines[0]
    good_value, target[field] = target[field], value
    with simulator.connection as connection, connection.cursor() as cursor:
        if field == "product":
            cursor.execute(
                f"INSERT INTO {erp.products.name} ({erp.products.key}, {erp.product_columns}) "
                "VALUES (%s, 'Test', 'test', %s) ON CONFLICT DO NOTHING", (value, lines[0]["price"]),
            )
        cursor.execute(
            f"INSERT INTO {erp.orders.name} ({erp.orders.key}, {erp.order_columns}) VALUES (%s, %s, %s, %s, %s)",
            (order_key, rng.choice(sorted(simulator.customers)), order["date"], erp.statuses["open"], order["currency"]),
        )
        execute_values(
            cursor, f"INSERT INTO {erp.lines.name} ({erp.lines.key}, {erp.line_columns}) VALUES %s",
            [(line["key"], order_key, line["product"], 10, line["price"]) for line in lines],
        )
        simulator._log(cursor, op_no, "insert", {"table": erp.orders.name, "keys": [order_key], "defect": defect})
    return order_key, lines[0]["key"], good_value


def _correct(simulator, op_no, defect, field, order_key, line_key, good_value) -> None:
    erp = simulator.erp
    with simulator.connection as connection, connection.cursor() as cursor:
        if field == "date":
            table, keys = erp.orders, [order_key]
            column = erp.order_columns.split(", ")[1]
            where, parameters = f"{table.key} = %s", (order_key,)
        else:
            table, keys = erp.lines, [[order_key, line_key]]
            column = erp.line_columns.split(", ")[3]
            where, parameters = f"{erp.line_order} = %s AND {table.key} = %s", (order_key, line_key)
        cursor.execute(
            f"UPDATE {table.name} SET {column} = %s, {table.modified_at} = now() WHERE {where}", (good_value, *parameters)
        )
        simulator._log(cursor, op_no, "update", {"table": table.name, "keys": keys, "defect": f"{defect}_repaired"})
