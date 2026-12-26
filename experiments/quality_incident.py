"""Simulate a real incident: a script breaks the currency of 300 French orders, then someone repairs them.

    python -m experiments.quality_incident break
    python -m experiments.quality_incident repair
"""

import sys
from contextlib import closing

from generator.__main__ import REGISTER_DIRECTORY
from generator.database import connect
from generator.erps import ERP_FR as ERP
from generator.register import Register
from generator.simulator import Simulator

BROKEN, ORDERS = "XXX", 300


def main() -> None:
    action = sys.argv[1] if len(sys.argv) == 2 else ""
    if action not in ("break", "repair"):
        raise SystemExit(__doc__)
    old, new = ("EUR", BROKEN) if action == "break" else (BROKEN, "EUR")
    with closing(connect(ERP)) as connection:
        simulator = Simulator(ERP, connection, Register(REGISTER_DIRECTORY, ERP.name))
        _, op_no = simulator.register.recover(connection)
        with connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE commandes SET devise = %s, date_modif = now() WHERE num_commande IN "
                "(SELECT num_commande FROM commandes WHERE devise = %s ORDER BY num_commande LIMIT %s) RETURNING num_commande",
                (new, old, ORDERS),
            )
            keys = sorted(key for (key,) in cursor)
            simulator._log(cursor, op_no + 1, "update", {"table": "commandes", "keys": keys, "incident": action})
    print(f"{len(keys)} orders: currency {old} -> {new}")


if __name__ == "__main__":
    main()
