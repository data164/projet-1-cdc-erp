"""Measure the loss of the batch extraction for one ERP."""

from batch.extract import BatchLake
from common.rows import index_by_key, primary_key, read_rows
from generator.register import Register
from measure.loss import Loss, changes_since, measure_loss


def batch_loss(lake: BatchLake, connection, register: Register) -> Loss:
    source, copy = {}, {}
    with connection, connection.cursor() as cursor:
        for table in lake.erp.tables:
            key_columns = primary_key(cursor, table)
            source[table.name] = index_by_key(read_rows(cursor, table), key_columns)
            copy[table.name] = lake.rebuild_copy(table, key_columns)
    changes = changes_since(register.records(), lake.extractions()[0].snapshot)
    return measure_loss(lake.erp, source, copy, changes)
