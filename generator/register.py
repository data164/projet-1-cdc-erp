"""Register of every operation done by the generator: one JSON line per operation.

It is the reference used later to count the operations that never reached the warehouse.
The line is written just BEFORE the commit, with the transaction id. After a crash, PostgreSQL
tells whether that transaction was committed, so the register always matches the ERP.
"""

import json
import os
from pathlib import Path


class Register:
    def __init__(self, directory: Path, source: str):
        self.path = directory / f"{source}.jsonl"

    def append(self, record: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8", newline="\n") as file:
            file.write(json.dumps(record) + "\n")
            file.flush()
            os.fsync(file.fileno())  # really on disk before the database commit

    def records(self) -> list[dict]:
        return [json.loads(line) for line in self.path.read_text(encoding="utf-8").splitlines()]

    def recover(self, connection) -> tuple[dict, int]:
        """Return the initial load record and the number of the last committed operation."""
        lines = self.path.read_text(encoding="utf-8").splitlines() if self.path.exists() else []
        if lines and not self._is_committed(lines[-1], connection):
            lines.pop()
            temporary = self.path.with_suffix(".tmp")
            temporary.write_text("".join(line + "\n" for line in lines), encoding="utf-8", newline="\n")
            temporary.replace(self.path)
        if not lines:
            raise SystemExit(f"{self.path.stem}: no initial load found, run 'load' first")
        return json.loads(lines[0]), json.loads(lines[-1])["op_no"]

    @staticmethod
    def _is_committed(line: str, connection) -> bool:
        try:
            transaction_id = json.loads(line)["transaction_id"]
        except json.JSONDecodeError:  # half-written line: the commit never happened
            return False
        with connection, connection.cursor() as cursor:
            cursor.execute("SELECT pg_xact_status(%s::xid8)", (transaction_id,))
            return cursor.fetchone()[0] == "committed"
