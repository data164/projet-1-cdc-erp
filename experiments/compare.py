"""Batch against CDC, on the same ERPs, at the same time, with the same operations.

    python -m experiments.compare --yes      (empties the three ERPs, then fills them again)

1. initial load (seed 42) and 500 operations;
2. full copy for the batch, initial copy for the CDC;
3. ten days of 96 operations, with one batch extraction per day, while the CDC reads continuously;
4. day 4: the reader is killed while the ERP is working, and restarted at the end of the day;
   day 7: the reader crashes exactly between "write to disk" and "confirm to PostgreSQL";
5. generator stopped, reader caught up: both copies are compared with the ERP.
"""

import argparse
import json
import multiprocessing
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass

from batch.__main__ import LAKE_DIRECTORY, percent
from batch.extract import BatchLake
from batch.loss import batch_loss
from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake
from cdc.loss import Delivery, cdc_loss, check_delivery
from cdc.reader import CdcReader, ensure_reader_role, slot_name, wait_until_caught_up
from generator.__main__ import REGISTER_DIRECTORY, reset
from generator.database import PROJECT_ROOT, connect, fingerprint
from generator.erps import ERPS, Erp
from generator.register import Register
from generator.simulator import Simulator
from measure.loss import Loss

SEED, CUSTOMERS, ORDERS, OPERATIONS_BEFORE = 42, 200, 2000, 500
DAYS, OPERATIONS_PER_DAY = 10, 96
KILL_DAY, KILL_AFTER_OPERATIONS, CRASH_DAY = 4, 40, 7
CRASH_EXIT_CODE = 17
REPORT_FILE = PROJECT_ROOT / "data" / "reports" / "batch_vs_cdc.json"


class CrashBeforeConfirm(CdcReader):
    """Fault injection: dies after its second file, before telling PostgreSQL."""

    writes = 0

    def _write(self):
        super()._write()
        self.writes += 1
        if self.writes == 2:
            os._exit(CRASH_EXIT_CODE)  # immediate death: no cleanup, no message to PostgreSQL


def reader_process(erp_name: str, crash: bool, stop) -> None:
    erp = ERPS[erp_name]
    (CrashBeforeConfirm if crash else CdcReader)(erp, CdcLake(CDC_LAKE_DIRECTORY, erp)).run(stop)


class ReaderProcess:
    """The reader runs in its own process, so it can really be killed."""

    def __init__(self, erp: Erp, crash: bool = False):
        self.stop_event = multiprocessing.Event()
        self.process = multiprocessing.Process(target=reader_process, args=(erp.name, crash, self.stop_event))
        self.process.start()

    def stop(self) -> None:
        self.stop_event.set()
        self.process.join(timeout=30)
        if self.process.exitcode != 0:
            raise RuntimeError(f"the reader did not stop normally (exit code {self.process.exitcode})")


@dataclass
class Result:
    batch: Loss
    cdc: Loss
    delivery: Delivery
    fingerprint: str
    events: list[str]


def drop_slot(connection, slot: str) -> None:
    with connection, connection.cursor() as cursor:
        cursor.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", (slot,))


def compare(erp: Erp) -> Result:
    register, slot = Register(REGISTER_DIRECTORY, erp.name), slot_name(erp.name)
    batch_lake, cdc_lake = BatchLake(LAKE_DIRECTORY, erp), CdcLake(CDC_LAKE_DIRECTORY, erp)
    events = []
    with closing(connect(erp)) as connection:
        drop_slot(connection, slot)  # an old slot would mix two experiments: start from a new initial copy
        reset(erp, argparse.Namespace(yes=True), None)
        ensure_reader_role(erp)
        Simulator(erp, connection, register).load(SEED, CUSTOMERS, ORDERS)

        def run(count: int) -> None:
            Simulator(erp, connection, register).run(count, 0, threading.Event())

        run(OPERATIONS_BEFORE)
        batch_lake.extract(connection, "full")
        reader = ReaderProcess(erp)
        wait_until_caught_up(connection, slot)

        for day in range(1, DAYS + 1):
            if day == KILL_DAY:
                first = len(register.records())
                worker = threading.Thread(target=run, args=(OPERATIONS_PER_DAY,))
                worker.start()
                while len(register.records()) < first + KILL_AFTER_OPERATIONS:
                    time.sleep(0.02)
                reader.process.kill()
                reader.process.join()
                killed_at = len(register.records()) - 1
                worker.join()
                events.append(f"day {day}: reader killed at operation {killed_at}, restarted after operation {len(register.records()) - 1}")
                reader = ReaderProcess(erp)
            elif day == CRASH_DAY:
                reader.stop()
                reader = ReaderProcess(erp, crash=True)
                run(OPERATIONS_PER_DAY)
                reader.process.join(timeout=30)
                if reader.process.exitcode != CRASH_EXIT_CODE:
                    raise RuntimeError(f"{erp.name}: the crash did not happen as planned")
                events.append(f"day {day}: reader crashed between write and confirm, then restarted")
                reader = ReaderProcess(erp)
            else:
                run(OPERATIONS_PER_DAY)
            batch_lake.extract(connection, "incremental")

        wait_until_caught_up(connection, slot)
        reader.stop()
        return Result(
            batch=batch_loss(batch_lake, connection, register),
            cdc=cdc_loss(cdc_lake, connection, register),
            delivery=check_delivery(cdc_lake, register),
            fingerprint=fingerprint(erp, connection)[:16],
            events=events,
        )


def print_results(results: dict[str, Result]) -> None:
    def line(label, value):
        print(f"{label:<46}" + "".join(f"{value(result):>18}" for result in results.values()))

    for name, result in results.items():
        for event in result.events:
            print(f"{name} {event}")
    print(f"\n{'':<46}" + "".join(f"{name:>18}" for name in results))
    line("Final fingerprint of the ERP", lambda r: r.fingerprint)
    line("Rows compared, batch", lambda r: r.batch.compared_rows)
    line("Rows compared, CDC", lambda r: r.cdc.compared_rows)
    for title, get in (("BATCH", lambda r: r.batch), ("CDC", lambda r: r.cdc)):
        print(title)
        line("  wrong rows, deletes", lambda r: get(r).wrong_by_cause("delete"))
        line("  wrong rows, bulk updates", lambda r: get(r).wrong_by_cause("bulk_update"))
        line("  wrong rows, unexplained", lambda r: get(r).wrong_by_cause("unexplained"))
        line("  WRONG ROWS", lambda r: percent(get(r).wrong_total, get(r).compared_rows))
        line("  deleted orders still in the copy", lambda r: f"{len(get(r).ghost_orders)} / {get(r).changes['delete']}")
        line("  LOST CHANGES", lambda r: percent(get(r).lost_changes, sum(get(r).changes.values())))
    print("CDC DELIVERY")
    line("  changes in the raw files", lambda r: r.delivery.raw_changes)
    line("  duplicates in the raw files", lambda r: r.delivery.duplicates)
    line("  changes after removing duplicates", lambda r: r.delivery.unique_changes)
    line("  operations found exactly once", lambda r: f"{r.delivery.exactly_once} / {r.delivery.operations}")
    line("  transactions unknown to the register", lambda r: r.delivery.unknown_transactions)


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m experiments.compare")
    parser.add_argument("--yes", action="store_true", help="confirm that the three ERPs can be emptied")
    if not parser.parse_args().yes:
        raise SystemExit("This empties the three ERPs and fills them again. Add --yes to confirm.")
    with ThreadPoolExecutor(max_workers=len(ERPS)) as pool:
        results = dict(zip(ERPS, pool.map(compare, ERPS.values())))
    print_results(results)
    REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
    REPORT_FILE.write_text(json.dumps({
        name: {
            "fingerprint": result.fingerprint,
            "events": result.events,
            "batch_wrong_rows": result.batch.wrong_total, "batch_compared_rows": result.batch.compared_rows,
            "cdc_wrong_rows": result.cdc.wrong_total, "cdc_compared_rows": result.cdc.compared_rows,
            "cdc_delivery": {**vars(result.delivery), "duplicates": result.delivery.duplicates},
        }
        for name, result in results.items()
    }, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
