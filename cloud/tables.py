"""The tables of Athena: Parquet files in S3, described in the Glue catalog.

The columns are written here, so there is no Glue crawler to pay. tests_spark/test_tables.py checks
that they are the columns that Spark really writes.
"""

DATABASE = "disjonova"
SOURCES = ("erp_de", "erp_fr", "erp_us")

UNIFIED = {
    "customers": "customer_id string, source_key string, name string, city string, country string, modified_at timestamp",
    "products": "product_id string, source_key string, name string, family string, list_price decimal(12,2), "
                "list_price_currency string, list_price_eur decimal(12,2), modified_at timestamp",
    "orders": "order_id string, source_key string, customer_id string, order_date date, status string, currency string, "
              "units_per_eur decimal(12,2), rejected_lines int, modified_at timestamp",
    "order_lines": "line_id string, order_id string, product_id string, quantity int, unit_price decimal(12,2), "
                   "currency string, unit_price_eur decimal(12,2), amount_eur decimal(14,2), modified_at timestamp",
    "rejected_changes": "source string, entity string, source_table string, source_key string, action string, "
                        "reason string, rejected_value string, corrected_later boolean, commit_lsn bigint, seq int, "
                        "committed_at string, raw string",
}
ANALYTICS = {
    "dim_customer": "customer_id string, customer_name string, city string, country_code string, country_name string, "
                    "source_erp string",
    "dim_date": "date_key int, `date` date, year int, quarter int, month int, year_month string, weekday int",
    "dim_product": "product_id string, product_name string, family string",
    "fact_order_lines": "line_id string, order_id string, date_key int, customer_id string, product_id string, "
                        "status string, quantity int, unit_price_eur decimal(12,2), amount_eur decimal(14,2), "
                        "sales_eur decimal(14,2), original_unit_price decimal(12,2), original_currency string, "
                        "source_erp string",
}
LAYERS = {"unified": UNIFIED, "analytics": ANALYTICS}
PARTITIONED = {"customers", "products", "orders", "order_lines"}  # one folder per ERP: source=erp_fr/


def create_table(name: str, columns: str, location: str) -> str:
    lines = [f"CREATE EXTERNAL TABLE {DATABASE}.{name} ({columns})"]
    if name in PARTITIONED:
        lines.append("PARTITIONED BY (source string)")
    lines += ["STORED AS PARQUET", f"LOCATION '{location}'"]
    if name in PARTITIONED:
        # Athena works out the folders by itself: no need to register each partition in the catalog
        lines.append(
            "TBLPROPERTIES ('projection.enabled'='true', 'projection.source.type'='enum', "
            f"'projection.source.values'='{','.join(SOURCES)}')")
    return "\n".join(lines)
