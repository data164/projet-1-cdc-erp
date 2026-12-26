"""Business logic: what happens next in the ERP. No database here, so it is easy to test."""

import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from generator.catalog import CITIES, COMPANY_SUFFIXES, COMPANY_WORDS, PRODUCTS

# These weights drive the loss of the batch extraction: it misses "delete" and "bulk_update".
OPERATION_WEIGHTS = {"insert": 50, "update": 35, "delete": 10, "bulk_update": 5}
UPDATE_WEIGHTS = {"status": 50, "quantity": 35, "customer_city": 10, "product_price": 5}

ACTIVE_STATUSES = ("open", "shipped")  # the other statuses are final: delivered, cancelled

INITIAL_LOAD_START = datetime(2026, 1, 1)
RUN_START = datetime(2027, 1, 1)


@dataclass(frozen=True)
class OrderLine:
    product_index: int
    quantity: int
    unit_price_eur: Decimal


@dataclass(frozen=True)
class Order:
    order_date: date
    status: str
    lines: list[OrderLine]


@dataclass(frozen=True)
class Customer:
    name: str
    city: str


def make_rng(seed: int, source: str, op_no: int) -> random.Random:
    """One independent random generator per operation.

    Operation 501 gives the same result whether the generator ran in one go or was
    stopped and restarted after operation 500.
    """
    return random.Random(f"{seed}/{source}/{op_no}")


def pick(rng: random.Random, weights: dict[str, int]) -> str:
    return rng.choices(list(weights), weights=list(weights.values()), k=1)[0]


def choose_operation(rng: random.Random, has_orders: bool, has_active_orders: bool) -> str:
    possible = dict(OPERATION_WEIGHTS)
    if not has_orders:
        del possible["delete"]
    if not has_active_orders:
        del possible["update"], possible["bulk_update"]
    return pick(rng, possible)


def simulated_date(op_no: int) -> date:
    """Business date taken from a simulated clock (15 minutes per operation), not from the PC."""
    return (RUN_START + timedelta(minutes=15 * op_no)).date()


def initial_date(number: int, total: int) -> date:
    """Spread the initial orders evenly over the year 2026."""
    return (INITIAL_LOAD_START + timedelta(days=365 * (number - 1) / total)).date()


def make_customer(rng: random.Random, source: str) -> Customer:
    name = f"{rng.choice(COMPANY_WORDS)} {rng.choice(COMPANY_WORDS)} {rng.choice(COMPANY_SUFFIXES[source])}"
    return Customer(name=name, city=rng.choice(CITIES[source]))


def make_order(rng: random.Random, order_date: date, status: str = "open") -> Order:
    """Build an order in a neutral format, in EUR. Each ERP then translates it."""
    lines = []
    for product_index in rng.sample(range(len(PRODUCTS)), k=rng.randint(1, 5)):
        discount = rng.choice([Decimal("1.00"), Decimal("0.95"), Decimal("0.90")])
        price = PRODUCTS[product_index][7] * discount
        lines.append(OrderLine(product_index, rng.randint(1, 50), price))
    return Order(order_date=order_date, status=status, lines=lines)


def next_status(rng: random.Random, status: str) -> str:
    if status == "shipped":
        return "delivered"
    return pick(rng, {"shipped": 90, "cancelled": 10})
