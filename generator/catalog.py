"""Static reference data. Everything here is fictional."""

from decimal import Decimal

# (FR code, DE code, US code, FR name, DE name, US name, family, base price in EUR)
PRODUCTS = [
    ("DJ-DISJ-10A", "4711-010", "BRK-10A", "Disjoncteur 10A", "Leitungsschutzschalter 10A", "Circuit breaker 10A", "protection", Decimal("11.90")),
    ("DJ-DISJ-16A", "4711-016", "BRK-16A", "Disjoncteur 16A", "Leitungsschutzschalter 16A", "Circuit breaker 16A", "protection", Decimal("12.50")),
    ("DJ-DISJ-20A", "4711-020", "BRK-20A", "Disjoncteur 20A", "Leitungsschutzschalter 20A", "Circuit breaker 20A", "protection", Decimal("13.80")),
    ("DJ-DISJ-32A", "4711-032", "BRK-32A", "Disjoncteur 32A", "Leitungsschutzschalter 32A", "Circuit breaker 32A", "protection", Decimal("18.40")),
    ("DJ-DIFF-40A", "4712-040", "RCD-40A", "Interrupteur différentiel 40A", "FI-Schutzschalter 40A", "Residual current device 40A", "protection", Decimal("46.00")),
    ("DJ-DIFF-63A", "4712-063", "RCD-63A", "Interrupteur différentiel 63A", "FI-Schutzschalter 63A", "Residual current device 63A", "protection", Decimal("68.50")),
    ("DJ-CONT-25A", "4720-025", "CTR-25A", "Contacteur 25A", "Schütz 25A", "Contactor 25A", "control", Decimal("39.90")),
    ("DJ-CONT-40A", "4720-040", "CTR-40A", "Contacteur 40A", "Schütz 40A", "Contactor 40A", "control", Decimal("61.20")),
    ("DJ-RELT-01", "4721-001", "RLY-T01", "Relais thermique", "Thermorelais", "Thermal relay", "control", Decimal("33.70")),
    ("DJ-VARI-2K", "4730-002", "VFD-2K", "Variateur 2,2 kW", "Frequenzumrichter 2,2 kW", "Variable speed drive 2.2 kW", "drives", Decimal("289.00")),
    ("DJ-VARI-7K", "4730-007", "VFD-7K", "Variateur 7,5 kW", "Frequenzumrichter 7,5 kW", "Variable speed drive 7.5 kW", "drives", Decimal("612.00")),
    ("DJ-COFF-12", "4740-012", "ENC-12", "Coffret 12 modules", "Verteiler 12 Module", "Enclosure 12 modules", "enclosures", Decimal("27.30")),
    ("DJ-COFF-36", "4740-036", "ENC-36", "Coffret 36 modules", "Verteiler 36 Module", "Enclosure 36 modules", "enclosures", Decimal("74.90")),
    ("DJ-COMP-MO", "4750-001", "MTR-1P", "Compteur monophasé", "Wechselstromzähler", "Single-phase meter", "metering", Decimal("82.00")),
    ("DJ-COMP-TR", "4750-003", "MTR-3P", "Compteur triphasé", "Drehstromzähler", "Three-phase meter", "metering", Decimal("148.00")),
]

COMPANY_WORDS = ["Alba", "Boreal", "Cobalt", "Delta", "Elan", "Fjord", "Granit", "Helio", "Iris", "Jade", "Kappa", "Lumen", "Meridian", "Nova", "Onyx", "Prisma"]

COMPANY_SUFFIXES = {
    "erp_fr": ["Électricité", "Installations", "Bâtiment", "Énergie"],
    "erp_de": ["Elektrotechnik GmbH", "Anlagenbau GmbH", "Gebäudetechnik AG", "Energie GmbH"],
    "erp_us": ["Electric Inc.", "Contractors LLC", "Building Systems", "Energy Corp."],
}

CITIES = {
    "erp_fr": ["Lille", "Lyon", "Grenoble", "Nantes", "Toulouse", "Mâcon"],
    "erp_de": ["Berlin", "Hamburg", "München", "Köln", "Leipzig", "Stuttgart"],
    "erp_us": ["Boston", "Chicago", "Dallas", "Denver", "Nashville", "Seattle"],
}
