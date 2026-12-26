"""What happens when the reader stays stopped for too long and the journal goes over its limit?

    python -m experiments.lost_slot

On erp_fr only: the limit is lowered to 64MB, the ERP keeps working while nobody reads, PostgreSQL drops
the journal, then the reader is restarted. The limit of .env (1GB) is put back at the end, whatever happens.
"""

import os
import subprocess
import time
from contextlib import closing
from threading import Event, Thread

from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake
from cdc.loss import cdc_loss, check_delivery
from cdc.reader import CdcReader, slot_name, wait_until_caught_up
from generator.__main__ import REGISTER_DIRECTORY
from generator.database import PROJECT_ROOT, connect
from generator.erps import ERP_FR as ERP
from generator.register import Register
from generator.simulator import Simulator

SMALL_LIMIT, OPERATIONS, FILLER_MB = "64MB", 60, 160
SLOT = slot_name(ERP.name)


def restart_erp(**environment) -> None:
    """Recreate the container with another setting. The data is in a volume: it is kept."""
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", ERP.name],
        cwd=PROJECT_ROOT, env={**os.environ, **environment}, check=True, capture_output=True,
    )


def query(connection, statement: str):
    with connection, connection.cursor() as cursor:
        cursor.execute(statement)
        return cursor.fetchone()


def report(connection, step: str) -> str:
    limit = query(connection, "SHOW max_slot_wal_keep_size")[0]
    status, late, reason = query(connection, (
        "SELECT wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)), invalidation_reason "
        f"FROM pg_replication_slots WHERE slot_name = '{SLOT}'"
    ))
    print(f"{step:<42} limit {limit:>5}   slot {status:<10} not read yet {late}" + (f"   ({reason})" if reason else ""))
    return status


def read_until_caught_up(lake: CdcLake) -> None:
    stop = Event()
    reader = Thread(target=CdcReader(ERP, lake).run, args=(stop,))
    reader.start()
    try:
        with closing(connect(ERP)) as connection:
            wait_until_caught_up(connection, SLOT)
    finally:
        stop.set()
        reader.join()


def print_loss(lake: CdcLake, connection, step: str) -> None:
    loss = cdc_loss(lake, connection, Register(REGISTER_DIRECTORY, ERP.name))
    print(f"{step:<42} {loss.wrong_total} wrong rows out of {loss.compared_rows}")


def main() -> None:
    lake = CdcLake(CDC_LAKE_DIRECTORY, ERP)
    read_until_caught_up(lake)
    copies_before = lake.initial_copy()["consistent_point"]
    try:
        restart_erp(MAX_SLOT_WAL_KEEP_SIZE=SMALL_LIMIT)
        with closing(connect(ERP)) as connection:
            report(connection, "1. reader stopped, small limit")
            print_loss(lake, connection, "   copy against ERP")
            Simulator(ERP, connection, Register(REGISTER_DIRECTORY, ERP.name)).run(OPERATIONS, 0, Event())
            report(connection, f"2. {OPERATIONS} operations, nobody reads")
            previous = None
            for _ in range(FILLER_MB // 8):  # stands for other activity: the journal is shared by the whole server
                query(connection, "SELECT count(pg_logical_emit_message(false, 'filler', repeat('x', 1048576))) FROM generate_series(1, 8)")
                connection.autocommit = True
                with connection.cursor() as cursor:
                    cursor.execute("CHECKPOINT")  # the moment when PostgreSQL removes the old journal files
                connection.autocommit = False
                status = query(connection, f"SELECT wal_status FROM pg_replication_slots WHERE slot_name = '{SLOT}'")[0]
                if status != previous:
                    report(connection, "3. the journal grows")
                    previous = status
                if status == "lost":
                    break
            if previous != "lost":
                raise RuntimeError("the slot was not lost: the test proves nothing")
            print_loss(lake, connection, "4. slot lost, copy against ERP")

            started = time.monotonic()
            read_until_caught_up(lake)
            print(f"5. reader restarted: caught up in {time.monotonic() - started:.1f} s")
            print(f"   new initial copy: {lake.initial_copy()['consistent_point'] != copies_before}")
            report(connection, "   new slot")
            print_loss(lake, connection, "   copy against ERP")
    finally:
        restart_erp()
        print("Limit put back")
    with closing(connect(ERP)) as connection:
        report(connection, "6. normal limit")
        Simulator(ERP, connection, Register(REGISTER_DIRECTORY, ERP.name)).run(20, 0, Event())
        read_until_caught_up(lake)
        print_loss(lake, connection, "   after 20 more operations")
        delivery = check_delivery(lake, Register(REGISTER_DIRECTORY, ERP.name))
        print(f"   operations found exactly once since the new copy: {delivery.exactly_once} / {delivery.operations}")


if __name__ == "__main__":
    main()
