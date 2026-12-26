"""Command line: python -m generator {load,run,defects,show,reset}"""

import argparse
import json
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event

from generator.database import PROJECT_ROOT, connect, count_rows, fingerprint
from generator.defects import insert_defects
from generator.erps import ERPS, Erp
from generator.register import Register
from generator.simulator import Simulator

REGISTER_DIRECTORY = PROJECT_ROOT / "data" / "register"


def load(erp: Erp, args, stop: Event) -> str:
    with closing(connect(erp)) as connection:
        Simulator(erp, connection, Register(REGISTER_DIRECTORY, erp.name)).load(
            args.seed, args.customers, args.orders
        )
        return f"{erp.name}: loaded {count_rows(erp, connection)}"


def run(erp: Erp, args, stop: Event) -> str:
    with closing(connect(erp)) as connection:
        simulator = Simulator(erp, connection, Register(REGISTER_DIRECTORY, erp.name))
        try:
            done = simulator.run(args.operations, args.rate, stop)
        except BaseException:
            stop.set()  # one ERP failed: stop the two others cleanly
            raise
        return f"{erp.name}: {done} operations applied"


def defects(erp: Erp, args, stop: Event) -> str:
    with closing(connect(erp)) as connection:
        simulator = Simulator(erp, connection, Register(REGISTER_DIRECTORY, erp.name))
        return f"{erp.name}: {insert_defects(simulator)}"


def show(erp: Erp, args, stop: Event) -> str:
    register = Register(REGISTER_DIRECTORY, erp.name)
    lines = register.path.read_text(encoding="utf-8").splitlines() if register.path.exists() else []
    operations = Counter(json.loads(line)["operation"] for line in lines)
    with closing(connect(erp)) as connection:
        return "\n".join([
            f"{erp.name}",
            f"  rows        {count_rows(erp, connection)}",
            f"  operations  {dict(operations)}",
            f"  fingerprint {fingerprint(erp, connection)[:16]}",
        ])


def reset(erp: Erp, args, stop: Event) -> str:
    if not args.yes:
        raise SystemExit("reset empties the ERPs and deletes the register. Add --yes to confirm.")
    with closing(connect(erp)) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute(f"TRUNCATE {', '.join(table.name for table in erp.tables)}")
    Register(REGISTER_DIRECTORY, erp.name).path.unlink(missing_ok=True)
    return f"{erp.name}: emptied"


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m generator")
    commands = parser.add_subparsers(required=True)

    load_parser = commands.add_parser("load", help="fill the empty ERPs")
    load_parser.add_argument("--seed", type=int, default=42)
    load_parser.add_argument("--customers", type=int, default=200)
    load_parser.add_argument("--orders", type=int, default=2000)
    load_parser.set_defaults(command=load)

    run_parser = commands.add_parser("run", help="apply changes, until Ctrl+C by default")
    run_parser.add_argument("--operations", type=int, help="number of operations per ERP")
    run_parser.add_argument("--rate", type=float, default=2, help="operations per second and per ERP, 0 = no pause")
    run_parser.set_defaults(command=run)

    defects_parser = commands.add_parser("defects", help="add a few orders with unusable values")
    defects_parser.set_defaults(command=defects)

    commands.add_parser("show", help="show what the ERPs contain").set_defaults(command=show)

    reset_parser = commands.add_parser("reset", help="empty the ERPs")
    reset_parser.add_argument("--yes", action="store_true")
    reset_parser.set_defaults(command=reset)

    args = parser.parse_args()
    stop = Event()
    # The three ERPs live in parallel, one thread and one connection each
    with ThreadPoolExecutor(max_workers=len(ERPS)) as pool:
        futures = [pool.submit(args.command, erp, args, stop) for erp in ERPS.values()]
        try:
            while not all(future.done() for future in futures):
                time.sleep(0.1)
        except KeyboardInterrupt:
            print("Stopping after the current operation...")
            stop.set()
    for future in futures:
        print(future.result())


if __name__ == "__main__":
    main()
