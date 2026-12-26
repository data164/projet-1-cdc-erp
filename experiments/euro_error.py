"""How many euros is the batch wrong by? Same moment and same operations as experiments.compare.

    python -m experiments.euro_error

The ERPs have changed since the comparison. The true total comes from temporary databases where the same
operations are played again. Their fingerprint must be the one of the comparison, otherwise we stop.
The batch and CDC copies come from the raw files, read as they were at the last batch extraction.
"""

import json
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event

from batch.__main__ import LAKE_DIRECTORY
from batch.extract import BatchLake
from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake, apply_changes, read_records, unique_in_order
from common.rows import Rows, index_by_key, primary_key, read_rows
from experiments.compare import CUSTOMERS, DAYS, OPERATIONS_BEFORE, OPERATIONS_PER_DAY, ORDERS, REPORT_FILE, SEED
from generator.database import PROJECT_ROOT, connect, fingerprint
from generator.erps import ERPS, Erp
from generator.register import Register
from generator.simulator import Simulator
from measure.loss import is_visible
from measure.sales import MEASURES, Error, compare_sales, order_values
from unify.config import load_config

OUTPUT = PROJECT_ROOT / "data" / "lake" / "reports" / "method_comparison.jsonl"
CONFIG = load_config()


def execute(erp: Erp, statement: str) -> None:
    with closing(connect(erp)) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(statement)


def true_rows(erp: Erp, expected_fingerprint: str) -> dict[str, Rows]:
    database = f"replay_{uuid.uuid4().hex[:12]}"
    execute(erp, f"CREATE DATABASE {database}")
    try:
        with closing(connect(erp, database)) as connection, tempfile.TemporaryDirectory() as directory:
            with connection, connection.cursor() as cursor:
                cursor.execute("SET synchronous_commit = off")  # temporary data: no need to wait for the disk
                cursor.execute((PROJECT_ROOT / "sql" / erp.name / "schema.sql").read_text(encoding="utf-8"))
            simulator = Simulator(erp, connection, Register(Path(directory), erp.name))
            simulator.load(SEED, CUSTOMERS, ORDERS)
            simulator.run(OPERATIONS_BEFORE + DAYS * OPERATIONS_PER_DAY, 0, Event())
            found = fingerprint(erp, connection)[:16]
            if found != expected_fingerprint:
                raise SystemExit(f"{erp.name}: fingerprint {found}, expected {expected_fingerprint}")
            with connection, connection.cursor() as cursor:
                return {t.name: index_by_key(read_rows(cursor, t), primary_key(cursor, t)) for t in erp.tables}
    finally:
        execute(erp, f"DROP DATABASE {database}")


def cdc_rows_at(lake: CdcLake, snapshot: str) -> dict[str, Rows]:
    """The CDC copy as it was at a past moment: the raw files keep the whole history."""
    last_transaction = int(snapshot.split(":")[1])
    copy = [c for c in read_records(lake.manifest) if int(c["snapshot"].split(":")[1]) <= last_transaction][-1]
    keys = copy["primary_keys"]
    rows = {t: index_by_key(read_records(lake._copy_file(t, copy["consistent_point"])), k) for t, k in keys.items()}
    changes = [
        change for path in lake.changes_directory.glob("commit_date=*/*.jsonl") for change in read_records(path)
        if change["commit_lsn"] >= copy["consistent_point"] and is_visible(int(change["transaction_id"]), snapshot)
    ]
    apply_changes(rows, unique_in_order(changes), keys)
    return rows


def measure(erp: Erp) -> dict[str, dict[str, Error]]:
    report = json.loads(REPORT_FILE.read_text(encoding="utf-8"))[erp.name]
    batch_lake = BatchLake(LAKE_DIRECTORY, erp)
    cdc_lake = CdcLake(CDC_LAKE_DIRECTORY, erp)
    keys = cdc_lake.initial_copy()["primary_keys"]
    batch = {table.name: batch_lake.rebuild_copy(table, keys[table.name]) for table in erp.tables}
    cdc = cdc_rows_at(cdc_lake, batch_lake.extractions()[-1].snapshot)
    truth = true_rows(erp, report["fingerprint"])
    rules, units = CONFIG["sources"][erp.name], CONFIG["exchange_rates"]["units_per_eur"]
    values = {name: order_values(rows, rules, units) for name, rows in (("truth", truth), ("batch", batch), ("cdc", cdc))}
    return {method: compare_sales(values["truth"], values[method]) for method in ("batch", "cdc")}


def main() -> None:
    with ThreadPoolExecutor(max_workers=len(ERPS)) as pool:
        results = dict(zip(ERPS, pool.map(measure, ERPS.values())))
    records = []
    for measure_name in MEASURES:
        print(f"\n{measure_name.upper():<12}{'truth':>16}{'batch':>16}{'batch error':>14}{'%':>8}{'deleted':>14}{'status':>14}{'other':>8}{'CDC error':>11}")
        totals = [0] * 7
        for name, methods in results.items():
            batch, cdc = methods["batch"][measure_name], methods["cdc"][measure_name]
            row = [batch.truth, batch.copy, batch.total, *batch.causes.values(), cdc.total]
            totals = [a + b for a, b in zip(totals, row)]
            print_row(name, row)
            country = CONFIG["country_names"][ERPS[name].country]
            for method, amount, error in (("truth", batch.truth, 0), ("batch", batch.copy, batch.total), ("cdc", cdc.copy, cdc.total)):
                records.append({"source_erp": name, "country_name": country, "method": method, "measure": measure_name,
                                "amount_eur": str(amount), "error_eur": str(error)})
        print_row("total", totals)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8", newline="\n")


def print_row(name: str, row: list) -> None:
    truth, copy, error, deleted, status, other, cdc = row
    print(f"{name:<12}{truth:>16,}{copy:>16,}{error:>14,}{100 * error / truth:>8.2f}{deleted:>14,}{status:>14,}{other:>8,}{cdc:>11,}")


if __name__ == "__main__":
    main()
