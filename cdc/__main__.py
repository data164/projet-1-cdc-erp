"""Command line: python -m cdc {setup,read,status,check}"""

import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event

from cdc.lake import CDC_LAKE_DIRECTORY, CdcLake
from cdc.monitor import journal_problems
from cdc.reader import CdcReader, ensure_reader_role, slot_name, wait_until_caught_up
from generator.database import connect
from generator.erps import ERPS, Erp


def read(erp: Erp, stop: Event) -> None:
    try:
        CdcReader(erp, CdcLake(CDC_LAKE_DIRECTORY, erp)).run(stop)
    except BaseException:
        stop.set()  # one reader failed: stop the others cleanly, nothing is lost
        raise


def status(erp: Erp) -> str:
    with closing(connect(erp)) as connection, connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)), "
            "pg_size_pretty(safe_wal_size) FROM pg_replication_slots WHERE slot_name = %s", (slot_name(erp.name),),
        )
        row = cursor.fetchone()
    if row is None:
        return f"{erp.name}: no slot"
    active, wal_status, late, safe = row
    return f"{erp.name}: reader {'connected' if active else 'stopped'}, journal {wal_status}, not read yet: {late}, room left before losing the slot: {safe}"


def wait_for_all(stop: Event) -> None:
    try:
        for erp in ERPS.values():
            with closing(connect(erp)) as connection:
                wait_until_caught_up(connection, slot_name(erp.name))
    finally:
        stop.set()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m cdc")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("setup", help="create the account of the reader in each ERP")
    read_parser = commands.add_parser("read", help="follow the three journals, until Ctrl+C")
    read_parser.add_argument("--once", action="store_true", help="stop as soon as everything has been read")
    commands.add_parser("status", help="show the slots")
    commands.add_parser("check", help="fail if a reader is stopped or if a journal grows too much")
    args = parser.parse_args()
    if args.command == "setup":
        for erp in ERPS.values():
            ensure_reader_role(erp)
            print(f"{erp.name}: reader account ready")
    elif args.command == "check":
        problems = [problem for erp in ERPS.values() for problem in journal_problems(erp)]
        if problems:
            raise SystemExit("\n".join(problems))
        print("the three readers are connected and the journals are under control")
    elif args.command == "status":
        for erp in ERPS.values():
            print(status(erp))
    else:
        stop = Event()
        with ThreadPoolExecutor(max_workers=len(ERPS)) as pool:
            futures = [pool.submit(read, erp, stop) for erp in ERPS.values()]
            print("Reading the journals, Ctrl+C to stop")
            try:
                if args.once:
                    wait_for_all(stop)
                while not all(future.done() for future in futures):
                    time.sleep(0.2)
            except KeyboardInterrupt:
                print("Writing what was received, then stopping...")
                stop.set()
        for future in futures:
            future.result()


if __name__ == "__main__":
    main()
