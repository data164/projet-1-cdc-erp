"""Rules of the unification. They live in the config folder, not in the code."""

import csv
import json
from pathlib import Path

CONFIG_DIRECTORY = Path(__file__).resolve().parent.parent / "config"


def load_config(directory: Path = CONFIG_DIRECTORY) -> dict:
    config = json.loads((directory / "unification.json").read_text(encoding="utf-8"))
    with (directory / "product_mapping.csv").open(encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))
    # (source, code in this ERP, common product id)
    config["product_mapping"] = [(source, row[source], row["product_id"]) for row in rows for source in config["sources"]]
    return config
