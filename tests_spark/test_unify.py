"""Small raw files written by hand, to control each case. Runs in the Spark container."""

import json
import shutil
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql.types import StructType

from cloud.tables import PARTITIONED, UNIFIED
from unify.config import load_config
from unify.pipeline import build
from unify.session import create_session

CONFIG = load_config()
START = 1000
WHEN = "2027-01-15 10:00:00+00"


@pytest.fixture(scope="session")
def spark():
    session = create_session()
    yield session
    session.stop()


# The same order in the three ERPs: 10 circuit breakers at 12.50 EUR, shipped on 15 January 2027
def fr_order(key="CMD-1", **changed):
    return {"num_commande": key, "code_client": "CLI-1", "date_commande": "15/01/2027", "statut": "EXPEDIEE", "devise": "EUR", "date_modif": WHEN, **changed}


def fr_line(key="CMD-1", number="1", **changed):
    return {"num_commande": key, "num_ligne": number, "ref_produit": "DJ-DISJ-16A", "quantite": "10", "prix_unitaire_ht": "12.50", "date_modif": WHEN, **changed}


def de_order(**changed):
    return {"auftragsnr": "700001", "kundennr": "100001", "auftragsdatum": "2027-01-15", "status": "V", "waehrung": "EUR", "geaendert_am": WHEN, **changed}


def de_line(**changed):
    return {"auftragsnr": "700001", "position": "1", "artikelnr": "4711-016", "menge": "10", "einzelpreis": "12,50", "geaendert_am": WHEN, **changed}


def us_order(**changed):
    return {"order_id": "aaaa", "customer_id": "cccc", "order_date": "01/15/2027", "status": "shipped", "currency": "USD", "updated_at": WHEN, **changed}


def us_line(**changed):
    return {"line_id": "bbbb", "order_id": "aaaa", "sku": "BRK-16A", "qty": "10", "unit_price": "13.50", "updated_at": WHEN, **changed}


class Lake:
    def __init__(self, directory):
        self.directory, self.lsn = directory, START
        self.files = 0

    def initial(self, source, **rows):
        folder = self.directory / "initial_copy" / f"source={source}"
        tables = CONFIG["sources"][source]["tables"].values()
        for table in tables:
            path = folder / f"table={table['name']}" / f"{START:016X}.jsonl"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("".join(json.dumps(row) + "\n" for row in rows.get(table["name"], [])), encoding="utf-8")
        keys = {table["name"]: table["primary_key"] for table in tables}
        (folder / "_initial_copies.jsonl").write_text(json.dumps({"consistent_point": START, "primary_keys": keys}), encoding="utf-8")
        (self.directory / "changes" / f"source={source}" / "commit_date=2027-01-15").mkdir(parents=True, exist_ok=True)

    def transaction(self, source, *changes, lsn=None):
        """changes: (table, action, key, row). Each call writes one file."""
        if lsn is None:
            self.lsn += 10
            lsn = self.lsn
        self.files += 1
        path = self.directory / "changes" / f"source={source}" / "commit_date=2027-01-15" / f"{self.files:04d}.jsonl"
        path.write_text("".join(json.dumps({
            "source": source, "commit_lsn": lsn, "seq": seq, "committed_at": WHEN,
            "table": table, "action": action, "key": key, "row": row,
        }) + "\n" for seq, (table, action, key, row) in enumerate(changes, 1)), encoding="utf-8")


@pytest.fixture
def lake(tmp_path):
    lake = Lake(tmp_path)
    for source in CONFIG["sources"]:
        lake.initial(source)
    return lake


@pytest.fixture
def run(spark, lake):
    def run():
        result = build(spark, lake.directory, CONFIG)
        tables = {name: [row.asDict() for row in table.collect()] for name, table in result.tables.items()}
        assert result.counts["events"] == result.counts["events_applied"] + result.counts["events_rejected"]
        return tables, [row.asDict() for row in result.rejects.collect()], result.counts

    return run


def insert(table, row):
    return (table, "insert", row, row)


def fr_key(key="CMD-1"):
    return {"num_commande": key}


def reasons(rejects):
    return sorted((row["entity"], row["source_key"], row["reason"], row["rejected_value"]) for row in rejects)


def test_the_same_order_becomes_identical_in_the_three_erps(lake, run):
    lake.initial("erp_fr", commandes=[fr_order()], lignes_commande=[fr_line()])
    lake.transaction("erp_de", insert("auftraege", de_order()), insert("auftragspositionen", de_line()))
    lake.transaction("erp_us", insert("sales_orders", us_order()), insert("order_lines", us_line()))
    tables, rejects, _ = run()
    assert rejects == []
    assert {(row["order_date"], row["status"]) for row in tables["orders"]} == {(date(2027, 1, 15), "shipped")}
    assert {(row["product_id"], row["quantity"], row["unit_price_eur"], row["amount_eur"]) for row in tables["order_lines"]} == {
        ("PRD-002", 10, Decimal("12.50"), Decimal("125.00"))
    }
    assert sorted((row["unit_price"], row["currency"]) for row in tables["order_lines"]) == [
        (Decimal("12.50"), "EUR"), (Decimal("12.50"), "EUR"), (Decimal("13.50"), "USD"),
    ]


def test_athena_declares_the_columns_that_spark_writes(spark, lake):
    result = build(spark, lake.directory, CONFIG)
    written = {name: table.dtypes for name, table in result.tables.items()}
    assert {name for name, columns in written.items() if ("source", "string") in columns} == PARTITIONED
    # The column of the folders (source=erp_fr) is not in the files
    written = {name: [column for column in columns if column[0] != "source"] for name, columns in written.items()}
    assert {**written, "rejected_changes": result.rejects.dtypes} == {
        name: [(field.name, field.dataType.simpleString()) for field in StructType.fromDDL(columns)]
        for name, columns in UNIFIED.items()}


def test_an_erp_without_any_change_yet(lake, run):
    """Right after the installation, the reader has only made the initial copies."""
    lake.initial("erp_fr", commandes=[fr_order()], lignes_commande=[fr_line()])
    shutil.rmtree(lake.directory / "changes")
    tables, rejects, counts = run()
    assert [row["order_id"] for row in tables["orders"]] == ["erp_fr:CMD-1"]
    assert counts["raw_changes"] == 0
    assert rejects == []


def test_duplicates_order_of_commits_deletes_truncate_and_new_key(lake, run):
    lake.initial("erp_fr", commandes=[fr_order(key) for key in ("A", "B", "C")], lignes_commande=[fr_line("A"), fr_line("B")])
    # Written in the wrong order, and twice
    for lsn, status in ((3000, "LIVREE"), (2000, "EN_COURS"), (3000, "LIVREE")):
        lake.transaction("erp_fr", ("commandes", "update", fr_key("A"), fr_order("A", statut=status)), lsn=lsn)
    lake.transaction("erp_fr", ("commandes", "delete", fr_key("B"), None),
                     ("lignes_commande", "delete", {"num_commande": "B", "num_ligne": "1"}, None), lsn=4000)
    lake.transaction("erp_fr", ("commandes", "update", fr_key("C"), fr_order("Z")), lsn=5000)
    lake.initial("erp_de", auftraege=[de_order()])
    lake.transaction("erp_de", ("auftraege", "truncate", {}, None), lsn=2000)
    tables, rejects, counts = run()
    assert sorted((row["order_id"], row["status"]) for row in tables["orders"]) == [("erp_fr:A", "delivered"), ("erp_fr:Z", "shipped")]
    assert [row["order_id"] for row in tables["order_lines"]] == ["erp_fr:A"]
    assert rejects == [] and counts["duplicates_removed"] == 1


def test_every_reason_of_rejection(lake, run):
    orders = [
        fr_order("DATE", date_commande="31/02/2027"), fr_order("MONEY", devise="FRF"),
        fr_order("STATUS", statut="PERDUE"), fr_order("", code_client="CLI-1"), fr_order("OK"),
        fr_order("TWO", date_commande="", devise="FRF"),
    ]
    lines = [
        fr_line("OK", "1"), fr_line("OK", "2", ref_produit="???"), fr_line("OK", "3", quantite="0"),
        fr_line("OK", "4", prix_unitaire_ht="12,5O"), fr_line("OK", "5", prix_unitaire_ht="-1.00"), fr_line("DATE", "1"),
    ]
    lake.initial("erp_fr", commandes=orders, lignes_commande=lines)
    tables, rejects, counts = run()
    assert reasons(row for row in rejects if row["reason"] != "missing_key") == sorted([
        ("orders", "DATE", "unreadable_date", "31/02/2027"), ("orders", "MONEY", "unknown_currency", "FRF"),
        ("orders", "STATUS", "unknown_status", "PERDUE"), ("orders", "TWO", "unreadable_date", ""),
        ("orders", "TWO", "unknown_currency", "FRF"), ("order_lines", "OK/2", "unknown_product", "???"),
        ("order_lines", "OK/3", "invalid_quantity", "0"), ("order_lines", "OK/4", "unreadable_price", "12,5O"),
        ("order_lines", "OK/5", "negative_price", "-1.00"), ("order_lines", "DATE/1", "order_rejected", "DATE"),
    ])
    missing = [row for row in rejects if row["reason"] == "missing_key"]
    assert [row["source_key"] for row in missing] == [None] and '"code_client":"CLI-1"' in missing[0]["raw"]
    assert len(rejects) == 11 and counts["events_rejected"] == 9
    assert [(row["order_id"], row["rejected_lines"]) for row in tables["orders"]] == [("erp_fr:OK", 4)]
    assert [row["line_id"] for row in tables["order_lines"]] == ["erp_fr:OK/1"]


def test_the_last_valid_version_is_kept(lake, run):
    lake.initial("erp_fr", commandes=[fr_order("GOOD"), fr_order("BAD", date_commande="00/00/0000")])
    lake.transaction("erp_fr", ("commandes", "update", fr_key("GOOD"), fr_order("GOOD", statut="LIVREE", devise="???")))
    lake.transaction("erp_fr", ("commandes", "update", fr_key("BAD"), fr_order("BAD")))
    tables, rejects, _ = run()
    assert sorted((row["order_id"], row["status"]) for row in tables["orders"]) == [("erp_fr:BAD", "shipped"), ("erp_fr:GOOD", "shipped")]
    assert sorted((row["source_key"], row["corrected_later"]) for row in rejects) == [("BAD", True), ("GOOD", False)]


def test_a_rejected_order_that_is_deleted_leaves_nothing(lake, run):
    lake.initial("erp_fr", commandes=[fr_order(devise="FRF")], lignes_commande=[fr_line()])
    lake.transaction("erp_fr", ("commandes", "delete", fr_key(), None),
                     ("lignes_commande", "delete", {"num_commande": "CMD-1", "num_ligne": "1"}, None))
    tables, rejects, _ = run()
    assert tables["orders"] == tables["order_lines"] == []
    assert [(row["reason"], row["corrected_later"]) for row in rejects] == [("unknown_currency", True)]
