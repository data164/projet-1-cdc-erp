"""Command line: python -m batch {full,incremental,loss,experiment,order}"""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event

from batch.extract import BatchLake
from batch.loss import batch_loss
from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake
from common.rows import primary_key, read_rows
from generator.__main__ import REGISTER_DIRECTORY
from generator.database import PROJECT_ROOT, connect
from generator.erps import ERPS, Erp
from generator.register import Register
from generator.simulator import Simulator
from measure.loss import Loss

LAKE_DIRECTORY = PROJECT_ROOT / "data" / "lake" / "raw_batch"
REPORT_FILE = PROJECT_ROOT / "data" / "reports" / "batch_loss.json"


def percent(part: int, total: int) -> str:
    return f"{100 * part / total:.2f} %" if total else "-"


def print_losses(losses: dict[str, Loss]) -> None:
    def line(label, value):
        print(f"{label:<44}" + "".join(f"{value(loss):>12}" for loss in losses.values()))

    print(f"{'':<44}" + "".join(f"{name:>12}" for name in losses))
    line("Rows in the ERP", lambda l: l.source_rows)
    line("Rows compared (ERP + copy)", lambda l: l.compared_rows)
    line("Wrong rows, deletes (orders and lines)", lambda l: l.wrong_by_cause("delete"))
    line("Wrong rows, bulk updates", lambda l: l.wrong_by_cause("bulk_update"))
    line("Wrong rows, unexplained", lambda l: l.wrong_by_cause("unexplained"))
    line("WRONG ROWS / ROWS COMPARED", lambda l: percent(l.wrong_total, l.compared_rows))
    print()
    line("Changes since the full copy", lambda l: sum(l.changes.values()))
    line("Orders deleted", lambda l: l.changes["delete"])
    line("  still in the copy (lost)", lambda l: len(l.ghost_orders))
    line("  never copied (created and deleted between)", lambda l: l.deleted_never_copied)
    line("Orders closed by a bulk update", lambda l: l.changes["bulk_update"])
    line("  old status in the copy (lost)", lambda l: len(l.stale_orders))
    line("  correct (row also modified normally)", lambda l: l.bulk_updated_but_correct)
    line("  deleted later (counted as deletes)", lambda l: l.bulk_updated_then_deleted)
    line("LOST CHANGES / CHANGES", lambda l: percent(l.lost_changes, sum(l.changes.values())))


def experiment(erp: Erp, days: int, operations_per_day: int) -> list[Loss]:
    """Full copy, then each day: new operations, one extraction, one measure (generator stopped)."""
    register = Register(REGISTER_DIRECTORY, erp.name)
    lake = BatchLake(LAKE_DIRECTORY, erp)
    with closing(connect(erp)) as connection:
        lake.extract(connection, "full")
        losses = [batch_loss(lake, connection, register)]  # day 0: must be zero
        for _ in range(days):
            Simulator(erp, connection, register).run(operations_per_day, 0, Event())
            lake.extract(connection, "incremental")
            losses.append(batch_loss(lake, connection, register))
    return losses


def show_order(erp: Erp, order_key: str) -> None:
    """Look for one order in the ERP, in both copies and in the register."""
    lake = BatchLake(LAKE_DIRECTORY, erp)
    cdc_lake = CdcLake(CDC_LAKE_DIRECTORY, erp)
    cdc_copy = cdc_lake.rebuild_copy() if cdc_lake.initial_copy() else None
    with closing(connect(erp)) as connection, connection, connection.cursor() as cursor:
        for table, column in ((erp.orders, erp.orders.key), (erp.lines, erp.line_order)):
            in_erp = [row for row in read_rows(cursor, table) if row[column] == order_key]
            copy = lake.rebuild_copy(table, primary_key(cursor, table)).values()
            places = [("ERP       ", in_erp), ("BATCH COPY", [row for row in copy if row[column] == order_key])]
            if cdc_copy is not None:
                places.append(("CDC COPY  ", [row for row in cdc_copy[table.name].values() if row[column] == order_key]))
            for place, rows in places:
                print(f"{place} {table.name}: {len(rows)} row(s)")
                for row in rows:
                    print("       ", json.dumps(row, ensure_ascii=False))
    print("REGISTER")
    for record in Register(REGISTER_DIRECTORY, erp.name).records():
        keys = [key[0] if isinstance(key, list) else key for key in record.get("keys", [])]
        if order_key in keys:
            print(f"        operation {record['op_no']}: {record['operation']} at {record['logged_at']}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m batch")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("full", help="copy the ERPs entirely")
    commands.add_parser("incremental", help="copy the rows modified since the last extraction")
    commands.add_parser("loss", help="compare the ERPs with their copy (generator stopped)")
    experiment_parser = commands.add_parser("experiment", help="full copy, then days of changes and extractions")
    experiment_parser.add_argument("--days", type=int, default=10)
    experiment_parser.add_argument("--operations-per-day", type=int, default=96)
    order_parser = commands.add_parser("order", help="look for one order everywhere")
    order_parser.add_argument("erp", choices=ERPS)
    order_parser.add_argument("key")
    args = parser.parse_args()

    if args.command == "order":
        show_order(ERPS[args.erp], args.key)
        return

    def work(erp: Erp):
        if args.command == "experiment":
            return experiment(erp, args.days, args.operations_per_day)
        lake = BatchLake(LAKE_DIRECTORY, erp)
        with closing(connect(erp)) as connection:
            if args.command == "loss":
                return batch_loss(lake, connection, Register(REGISTER_DIRECTORY, erp.name))
            return lake.extract(connection, args.command)

    with ThreadPoolExecutor(max_workers=len(ERPS)) as pool:
        results = dict(zip(ERPS, pool.map(work, ERPS.values())))

    if args.command in ("full", "incremental"):
        for name, extraction in results.items():
            print(f"{name}: {extraction.kind} {extraction.row_counts}")
        return
    if args.command == "experiment":
        print("Wrong rows after each day")
        for day, losses in enumerate(zip(*results.values())):
            print(f"  day {day:>2}  " + "  ".join(f"{name}: {loss.wrong_total:>4}" for name, loss in zip(results, losses)))
        print()
        results = {name: losses[-1] for name, losses in results.items()}
    print_losses(results)
    REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
    REPORT_FILE.write_text(json.dumps({
        name: {
            "source_rows": loss.source_rows, "compared_rows": loss.compared_rows, "wrong_rows": loss.wrong_total,
            "wrong_rows_detail": {" / ".join(k): v for k, v in sorted(loss.wrong_rows.items())},
            "changes": loss.changes, "lost_changes": loss.lost_changes,
            "ghost_orders": loss.ghost_orders, "stale_orders": loss.stale_orders,
        }
        for name, loss in results.items()
    }, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
