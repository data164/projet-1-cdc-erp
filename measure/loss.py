"""Compare an ERP with its copy, row by row, and explain every wrong row with the register.

The generator must be stopped during the comparison, otherwise changes still on their way
would be counted as lost.
"""

from collections import Counter
from dataclasses import dataclass, field

from batch.extract import Rows
from generator.erps import Erp


@dataclass
class Changes:
    """What the generator did after the full copy, read from its register."""

    counts: Counter = field(default_factory=Counter)  # one bulk update of 8 orders = 8 changes
    deleted: dict[str, dict] = field(default_factory=dict)  # order key -> register record
    bulk_updated: dict[str, dict] = field(default_factory=dict)


@dataclass
class Loss:
    source_rows: int = 0
    compared_rows: int = 0  # rows present in the ERP, in the copy, or in both
    wrong_rows: Counter = field(default_factory=Counter)  # (table, problem, cause) -> rows
    changes: Counter = field(default_factory=Counter)
    ghost_orders: list[str] = field(default_factory=list)  # deleted in the ERP, still in the copy
    deleted_never_copied: int = 0
    stale_orders: list[str] = field(default_factory=list)  # bulk update never seen by the copy
    bulk_updated_then_deleted: int = 0
    bulk_updated_but_correct: int = 0

    @property
    def wrong_total(self) -> int:
        return sum(self.wrong_rows.values())

    def wrong_by_cause(self, cause: str) -> int:
        return sum(count for (_, _, row_cause), count in self.wrong_rows.items() if row_cause == cause)

    @property
    def lost_changes(self) -> int:
        return len(self.ghost_orders) + len(self.stale_orders)


def is_visible(transaction_id: int, snapshot: str) -> bool:
    """Was this transaction already committed when the snapshot was taken? Format: xmin:xmax:in_progress."""
    xmin, xmax, in_progress = snapshot.split(":")
    if transaction_id < int(xmin):
        return True
    return transaction_id < int(xmax) and str(transaction_id) not in in_progress.split(",")


def changes_since(records: list[dict], snapshot: str) -> Changes:
    changes = Changes()
    for record in records:
        if record["operation"] == "initial_load" or is_visible(int(record["transaction_id"]), snapshot):
            continue
        changes.counts[record["operation"]] += len(record["keys"])
        if record["operation"] == "delete":
            changes.deleted[record["keys"][0]] = record
        elif record["operation"] == "bulk_update":
            changes.bulk_updated.update({key: record for key in record["keys"]})
    return changes


def measure_loss(erp: Erp, source: dict[str, Rows], copy: dict[str, Rows], changes: Changes) -> Loss:
    loss = Loss(changes=changes.counts)
    for table in erp.tables:
        source_rows, copy_rows = source[table.name], copy[table.name]
        loss.source_rows += len(source_rows)
        loss.compared_rows += len(source_rows.keys() | copy_rows.keys())
        for key in source_rows.keys() | copy_rows.keys():
            expected, found = source_rows.get(key), copy_rows.get(key)
            if expected == found:
                continue
            problem = "missing" if found is None else "extra" if expected is None else "different"
            cause = _explain(erp, table.name, expected, found, changes)
            loss.wrong_rows[table.name, problem, cause] += 1

    orders, copied_orders = source[erp.orders.name], copy[erp.orders.name]
    for order in changes.deleted:
        if (order,) in copied_orders:
            loss.ghost_orders.append(order)
        else:
            loss.deleted_never_copied += 1
    for order in changes.bulk_updated:
        if (order,) not in orders:
            loss.bulk_updated_then_deleted += 1
        elif orders[order,] == copied_orders.get((order,)):
            loss.bulk_updated_but_correct += 1
        else:
            loss.stale_orders.append(order)
    return loss


def _explain(erp: Erp, table_name: str, expected, found, changes: Changes) -> str:
    """Only accept a cause that the register proves. Anything else is 'unexplained'."""
    if expected is None and table_name in (erp.orders.name, erp.lines.name):
        order_column = erp.orders.key if table_name == erp.orders.name else erp.line_order
        if found[order_column] in changes.deleted:
            return "delete"
    if expected is not None and found is not None and table_name == erp.orders.name:
        different_columns = {column for column in expected if expected[column] != found.get(column)}
        if different_columns == {erp.order_status} and expected[erp.orders.key] in changes.bulk_updated:
            return "bulk_update"
    return "unexplained"
