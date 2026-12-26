"""Measure the loss of the CDC, with the same comparison as the batch."""

from collections import Counter, defaultdict
from dataclasses import dataclass

from cdc.lake import CdcLake, unique_in_order
from common.rows import index_by_key, primary_key, read_rows
from generator.register import Register
from measure.loss import Loss, changes_since, is_visible, measure_loss


@dataclass
class Delivery:
    """Were the operations of the generator received, and how many times?"""

    raw_changes: int
    unique_changes: int
    operations: int
    exactly_once: int  # operations found once, with the right action and number of rows, duplicates removed
    unknown_transactions: int  # received, but absent from the register

    @property
    def duplicates(self) -> int:
        return self.raw_changes - self.unique_changes


def cdc_loss(lake: CdcLake, connection, register: Register) -> Loss:
    source = {}
    with connection, connection.cursor() as cursor:
        for table in lake.erp.tables:
            source[table.name] = index_by_key(read_rows(cursor, table), primary_key(cursor, table))
    changes = changes_since(register.records(), lake.initial_copy()["snapshot"])
    return measure_loss(lake.erp, source, lake.rebuild_copy(), changes)


def check_delivery(lake: CdcLake, register: Register) -> Delivery:
    """Second proof, independent from the final state: match each operation with its transaction."""
    raw = lake.read_changes()
    unique = unique_in_order(raw)
    received = defaultdict(Counter)
    for change in unique:
        received[change["transaction_id"]][change["table"], change["action"]] += 1
    snapshot = lake.initial_copy()["snapshot"]
    operations = [
        record for record in register.records()
        if record["operation"] != "initial_load" and not is_visible(int(record["transaction_id"]), snapshot)
    ]
    exactly_once = 0
    for record in operations:
        action = "update" if record["operation"] == "bulk_update" else record["operation"]
        exactly_once += received[record["transaction_id"]][record["table"], action] == len(record["keys"])
    known = {record["transaction_id"] for record in operations}
    return Delivery(
        raw_changes=len(raw), unique_changes=len(unique), operations=len(operations), exactly_once=exactly_once,
        unknown_transactions=len({change["transaction_id"] for change in unique} - known),
    )
