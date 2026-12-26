"""Turn the rows of an ERP, or of a copy, into euros. Used to give a price to the loss."""

from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal

from common.rows import Rows

CENT = Decimal("0.01")
MEASURES = {
    "sales": ("open", "shipped", "delivered"),  # everything except cancelled orders
    "delivered": ("delivered",),
    "to_deliver": ("open", "shipped"),
}


@dataclass(frozen=True)
class OrderValue:
    status: str
    amount_eur: Decimal


@dataclass
class Error:
    truth: Decimal = Decimal(0)
    copy: Decimal = Decimal(0)
    causes: dict[str, Decimal] = field(default_factory=lambda: {"deleted": Decimal(0), "status": Decimal(0), "other": Decimal(0)})

    @property
    def total(self) -> Decimal:
        return self.copy - self.truth


def order_values(rows: dict[str, Rows], rules: dict, units_per_eur: dict[str, str]) -> dict[str, OrderValue]:
    """Value of each order, with the same rules as the unified layer."""
    orders, lines = rules["tables"]["orders"], rules["tables"]["order_lines"]
    (order_key,) = orders["primary_key"]
    units, amounts = {}, {}
    for row in rows[orders["name"]].values():
        units[row[order_key]] = Decimal(units_per_eur[row[orders["columns"]["currency"]]])
        amounts[row[order_key]] = Decimal(0)
    columns = lines["columns"]
    for row in rows[lines["name"]].values():
        key = row[columns["order_key"]]
        price = Decimal(row[columns["unit_price"]].replace(rules["decimal_separator"], "."))
        amounts[key] += (price / units[key]).quantize(CENT, ROUND_HALF_UP) * int(row[columns["quantity"]])
    return {
        row[order_key]: OrderValue(rules["statuses"][row[orders["columns"]["status"]]], amounts[row[order_key]])
        for row in rows[orders["name"]].values()
    }


def compare_sales(truth: dict[str, OrderValue], copy: dict[str, OrderValue]) -> dict[str, Error]:
    """Error of the copy for each measure, order by order, with its cause."""
    errors = {}
    for measure, statuses in MEASURES.items():
        error = errors[measure] = Error()
        for key in truth.keys() | copy.keys():
            expected, found = truth.get(key), copy.get(key)
            true_amount = expected.amount_eur if expected and expected.status in statuses else Decimal(0)
            copy_amount = found.amount_eur if found and found.status in statuses else Decimal(0)
            error.truth += true_amount
            error.copy += copy_amount
            if expected is None:
                cause = "deleted"
            elif found and expected.status != found.status and expected.amount_eur == found.amount_eur:
                cause = "status"
            else:
                cause = "other"
            error.causes[cause] += copy_amount - true_amount
    return errors
