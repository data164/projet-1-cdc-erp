"""How each ERP names its tables and writes its values. This is where the three ERPs differ."""

import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

EUR_TO_USD = Decimal("1.08")  # fixed fictional rate, to keep the data reproducible


@dataclass(frozen=True)
class Table:
    name: str
    key: str
    modified_at: str


@dataclass(frozen=True)
class Erp:
    name: str
    port_variable: str
    country: str
    currency: str
    # Tables
    customers: Table
    products: Table
    orders: Table
    lines: Table
    # Other column names
    customer_columns: str  # name, city, country
    product_columns: str  # name, family, price
    order_columns: str  # customer, date, status, currency
    line_columns: str  # order, product, quantity, price
    city: str
    list_price: str
    order_status: str
    line_order: str
    line_quantity: str
    # Position of this ERP's code and label in catalog.PRODUCTS
    catalog_index: int
    statuses: dict[str, str]
    # Value formats. Keys are always handled as text in Python.
    customer_key: Callable[[random.Random, int], str]
    order_key: Callable[[random.Random, int], str]
    line_key: Callable[[random.Random, int], str]
    format_date: Callable[[date], str]
    format_price: Callable[[Decimal], str]

    @property
    def tables(self) -> tuple[Table, ...]:
        return (self.customers, self.products, self.orders, self.lines)


def round_cents(amount: Decimal) -> Decimal:
    return amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def seeded_uuid(rng: random.Random, _number: int) -> str:
    """uuid.uuid4() uses the randomness of the system, which would break reproducibility."""
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


ERP_FR = Erp(
    name="erp_fr", port_variable="ERP_FR_PORT", country="FR", currency="EUR",
    customers=Table("clients", "code_client", "date_modif"),
    products=Table("produits", "ref_produit", "date_modif"),
    orders=Table("commandes", "num_commande", "date_modif"),
    lines=Table("lignes_commande", "num_ligne", "date_modif"),
    customer_columns="raison_sociale, ville, pays",
    product_columns="libelle, famille, prix_unitaire_ht",
    order_columns="code_client, date_commande, statut, devise",
    line_columns="num_commande, ref_produit, quantite, prix_unitaire_ht",
    city="ville", list_price="prix_unitaire_ht", order_status="statut",
    line_order="num_commande", line_quantity="quantite",
    catalog_index=0,
    statuses={"open": "EN_COURS", "shipped": "EXPEDIEE", "delivered": "LIVREE", "cancelled": "ANNULEE"},
    customer_key=lambda rng, number: f"CLI-{number:06d}",
    order_key=lambda rng, number: f"CMD-{number:06d}",
    line_key=lambda rng, number: str(number),
    format_date=lambda day: day.strftime("%d/%m/%Y"),
    format_price=lambda eur: str(round_cents(eur)),
)

ERP_DE = Erp(
    name="erp_de", port_variable="ERP_DE_PORT", country="DE", currency="EUR",
    customers=Table("kunden", "kundennr", "geaendert_am"),
    products=Table("produkte", "artikelnr", "geaendert_am"),
    orders=Table("auftraege", "auftragsnr", "geaendert_am"),
    lines=Table("auftragspositionen", "position", "geaendert_am"),
    customer_columns="firmenname, ort, land",
    product_columns="bezeichnung, warengruppe, listenpreis",
    order_columns="kundennr, auftragsdatum, status, waehrung",
    line_columns="auftragsnr, artikelnr, menge, einzelpreis",
    city="ort", list_price="listenpreis", order_status="status",
    line_order="auftragsnr", line_quantity="menge",
    catalog_index=1,
    statuses={"open": "O", "shipped": "V", "delivered": "G", "cancelled": "S"},
    customer_key=lambda rng, number: str(100_000 + number),
    order_key=lambda rng, number: str(700_000 + number),
    line_key=lambda rng, number: str(number),
    format_date=lambda day: day.isoformat(),
    format_price=lambda eur: str(round_cents(eur)).replace(".", ","),
)

ERP_US = Erp(
    name="erp_us", port_variable="ERP_US_PORT", country="US", currency="USD",
    customers=Table("customers", "customer_id", "updated_at"),
    products=Table("products", "sku", "updated_at"),
    orders=Table("sales_orders", "order_id", "updated_at"),
    lines=Table("order_lines", "line_id", "updated_at"),
    customer_columns="company_name, city, country",
    product_columns="name, category, list_price_usd",
    order_columns="customer_id, order_date, status, currency",
    line_columns="order_id, sku, qty, unit_price",
    city="city", list_price="list_price_usd", order_status="status",
    line_order="order_id", line_quantity="qty",
    catalog_index=2,
    statuses={status: status for status in ("open", "shipped", "delivered", "cancelled")},
    customer_key=seeded_uuid,
    order_key=seeded_uuid,
    line_key=seeded_uuid,
    format_date=lambda day: day.strftime("%m/%d/%Y"),
    format_price=lambda eur: str(round_cents(eur * EUR_TO_USD)),
)

ERPS = {erp.name: erp for erp in (ERP_FR, ERP_DE, ERP_US)}
