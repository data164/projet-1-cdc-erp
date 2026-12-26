"""Applies the operations to one ERP."""

from datetime import datetime, timezone
from threading import Event

from psycopg2.extras import execute_values

from generator.catalog import CITIES, PRODUCTS
from generator.erps import Erp
from generator.operations import (
    ACTIVE_STATUSES,
    UPDATE_WEIGHTS,
    Customer,
    Order,
    choose_operation,
    initial_date,
    make_customer,
    make_order,
    make_rng,
    next_status,
    pick,
    simulated_date,
)
from generator.register import Register

INITIAL_STATUS_WEIGHTS = {"open": 25, "shipped": 25, "delivered": 45, "cancelled": 5}
NEW_CUSTOMER_PROBABILITY = 0.05
BULK_SIZE = (3, 10)


class Simulator:
    def __init__(self, erp: Erp, connection, register: Register):
        self.erp = erp
        self.connection = connection
        self.register = register
        self.customers: list[str] = []
        self.orders: dict[str, str] = {}  # order key -> neutral status

    # ---------- Initial load ----------

    def load(self, seed: int, customer_count: int, order_count: int) -> None:
        """Fill the empty ERP in a single transaction."""
        erp = self.erp
        rng = make_rng(seed, erp.name, 0)
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute(f"SELECT EXISTS (SELECT 1 FROM {erp.products.name})")
            if cursor.fetchone()[0]:
                raise SystemExit(f"{erp.name}: already filled, run 'reset --yes' first to start again")
            execute_values(
                cursor,
                f"INSERT INTO {erp.products.name} ({erp.products.key}, {erp.product_columns}) VALUES %s",
                [
                    (p[erp.catalog_index], p[erp.catalog_index + 3], p[6], erp.format_price(p[7]))
                    for p in PRODUCTS
                ],
            )
            customers = [
                (erp.customer_key(rng, number), make_customer(rng, erp.name))
                for number in range(1, customer_count + 1)
            ]
            self._insert_customers(cursor, customers)
            customer_keys = [key for key, _ in customers]
            orders = []
            for number in range(1, order_count + 1):
                status = pick(rng, INITIAL_STATUS_WEIGHTS)
                order = make_order(rng, initial_date(number, order_count), status)
                orders.append((erp.order_key(rng, number), rng.choice(customer_keys), order))
            self._insert_orders(cursor, rng, orders)
            self._log(cursor, 0, "initial_load", {
                "seed": seed, "customer_count": customer_count, "order_count": order_count,
            })

    # ---------- Continuous changes ----------

    def run(self, operation_count: int | None, rate: float, stop: Event) -> int:
        """Apply operations until the count is reached or stop is set. Return how many were done."""
        initial_load, last_op_no = self.register.recover(self.connection)
        self._read_state()
        done = 0
        while not stop.is_set() and (operation_count is None or done < operation_count):
            self._apply(initial_load, last_op_no + done + 1)
            done += 1
            if rate > 0:
                stop.wait(1 / rate)
        return done

    def _read_state(self) -> None:
        erp = self.erp
        neutral = {local: status for status, local in erp.statuses.items()}
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute(f"SELECT {erp.customers.key}::text FROM {erp.customers.name}")
            self.customers = [key for (key,) in cursor]
            cursor.execute(f"SELECT {erp.orders.key}::text, {erp.order_status} FROM {erp.orders.name}")
            self.orders = {key: neutral[status] for key, status in cursor}

    def _apply(self, initial_load: dict, op_no: int) -> None:
        """One operation = one transaction."""
        rng = make_rng(initial_load["seed"], self.erp.name, op_no)
        # Sorted, so the same seed picks the same rows whatever order PostgreSQL returns them in
        active = sorted(key for key, status in self.orders.items() if status in ACTIVE_STATUSES)
        operation = choose_operation(rng, bool(self.orders), bool(active))
        with self.connection, self.connection.cursor() as cursor:
            if operation == "insert":
                details = self._insert(cursor, rng, initial_load, op_no)
            elif operation == "update":
                details = self._update(cursor, rng, active)
            elif operation == "delete":
                details = self._delete(cursor, rng)
            else:
                details = self._bulk_update(cursor, rng, active)
            self._log(cursor, op_no, operation, details)
        # Leaving the "with" block commits the transaction

    def _insert(self, cursor, rng, initial_load, op_no) -> dict:
        # Numbers come from op_no, so the number of a deleted order is never used again
        if rng.random() < NEW_CUSTOMER_PROBABILITY:
            customer_key = self.erp.customer_key(rng, initial_load["customer_count"] + op_no)
            self._insert_customers(cursor, [(customer_key, make_customer(rng, self.erp.name))])
            self.customers.append(customer_key)
        else:
            customer_key = rng.choice(sorted(self.customers))
        order_key = self.erp.order_key(rng, initial_load["order_count"] + op_no)
        order = make_order(rng, simulated_date(op_no))
        self._insert_orders(cursor, rng, [(order_key, customer_key, order)])
        self.orders[order_key] = order.status
        return {"table": self.erp.orders.name, "keys": [order_key]}

    def _update(self, cursor, rng, active) -> dict:
        """A normal update: the application also sets the modification date."""
        erp = self.erp
        kind = pick(rng, UPDATE_WEIGHTS)
        if kind == "customer_city":
            table, column = erp.customers, erp.city
            key, value = rng.choice(sorted(self.customers)), rng.choice(CITIES[erp.name])
        elif kind == "product_price":
            product = rng.choice(PRODUCTS)
            table, column = erp.products, erp.list_price
            key, value = product[erp.catalog_index], erp.format_price(product[7] * rng.randint(95, 110) / 100)
        elif kind == "status":
            table, column = erp.orders, erp.order_status
            key = rng.choice(active)
            self.orders[key] = next_status(rng, self.orders[key])
            value = erp.statuses[self.orders[key]]
        else:
            return self._update_quantity(cursor, rng, rng.choice(active))
        cursor.execute(
            f"UPDATE {table.name} SET {column} = %s, {table.modified_at} = now() WHERE {table.key} = %s",
            (value, key),
        )
        return {"kind": kind, "table": table.name, "keys": [key]}

    def _update_quantity(self, cursor, rng, order_key) -> dict:
        erp, table = self.erp, self.erp.lines
        cursor.execute(f"SELECT {table.key}::text FROM {table.name} WHERE {erp.line_order} = %s", (order_key,))
        line_key = rng.choice(sorted(key for (key,) in cursor))
        cursor.execute(
            f"UPDATE {table.name} SET {erp.line_quantity} = %s, {table.modified_at} = now() "
            f"WHERE {erp.line_order} = %s AND {table.key} = %s",
            (rng.randint(1, 50), order_key, line_key),
        )
        return {"kind": "quantity", "table": table.name, "keys": [[order_key, line_key]]}

    def _delete(self, cursor, rng) -> dict:
        """Delete an order. PostgreSQL deletes its lines too (ON DELETE CASCADE)."""
        table = self.erp.orders
        key = rng.choice(sorted(self.orders))
        cursor.execute(f"DELETE FROM {table.name} WHERE {table.key} = %s", (key,))
        del self.orders[key]
        return {"table": table.name, "keys": [key]}

    def _bulk_update(self, cursor, rng, active) -> dict:
        """Close several orders at once, like a script run by hand on the database.

        It forgets the modification date on purpose: the batch extraction cannot see it.
        """
        erp, table = self.erp, self.erp.orders
        keys = rng.sample(active, k=min(rng.randint(*BULK_SIZE), len(active)))
        cursor.execute(
            f"UPDATE {table.name} SET {erp.order_status} = %s WHERE {table.key} IN %s",
            (erp.statuses["delivered"], tuple(keys)),
        )
        for key in keys:
            self.orders[key] = "delivered"
        return {"table": table.name, "keys": keys}

    # ---------- Shared helpers ----------

    def _insert_customers(self, cursor, customers: list[tuple[str, Customer]]) -> None:
        erp = self.erp
        execute_values(
            cursor,
            f"INSERT INTO {erp.customers.name} ({erp.customers.key}, {erp.customer_columns}) VALUES %s",
            [(key, customer.name, customer.city, erp.country) for key, customer in customers],
        )

    def _insert_orders(self, cursor, rng, orders: list[tuple[str, str, Order]]) -> None:
        erp = self.erp
        execute_values(
            cursor,
            f"INSERT INTO {erp.orders.name} ({erp.orders.key}, {erp.order_columns}) VALUES %s",
            [
                (key, customer_key, erp.format_date(order.order_date), erp.statuses[order.status], erp.currency)
                for key, customer_key, order in orders
            ],
        )
        execute_values(
            cursor,
            f"INSERT INTO {erp.lines.name} ({erp.lines.key}, {erp.line_columns}) VALUES %s",
            [
                (
                    erp.line_key(rng, number), key, PRODUCTS[line.product_index][erp.catalog_index],
                    line.quantity, erp.format_price(line.unit_price_eur),
                )
                for key, _, order in orders
                for number, line in enumerate(order.lines, start=1)
            ],
        )

    def _log(self, cursor, op_no: int, operation: str, details: dict) -> None:
        cursor.execute("SELECT pg_current_xact_id()::text")
        self.register.append({
            "op_no": op_no,
            "operation": operation,
            "transaction_id": cursor.fetchone()[0],
            "logged_at": datetime.now(timezone.utc).isoformat(),
            **details,
        })
