-- ERP United States: English names, USD, UUID keys (derived from the generator seed),
-- order date stored as text 'MM/DD/YYYY', order lines with their own UUID key.
-- updated_at is set by the application, not by a trigger: a bulk update can forget it.

CREATE TABLE customers (
    customer_id   UUID        PRIMARY KEY,
    company_name  TEXT        NOT NULL,
    city          TEXT,
    country       CHAR(2)     NOT NULL DEFAULT 'US',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
    sku             VARCHAR(20)   PRIMARY KEY,        -- BRK-16A
    name            TEXT          NOT NULL,
    category        TEXT,
    list_price_usd  NUMERIC(12,2) NOT NULL CHECK (list_price_usd >= 0),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE sales_orders (
    order_id     UUID        PRIMARY KEY,
    customer_id  UUID        NOT NULL REFERENCES customers (customer_id),
    order_date   VARCHAR(10) NOT NULL,                -- 'MM/DD/YYYY' (legacy text field)
    status       TEXT        NOT NULL CHECK (status IN ('open', 'shipped', 'delivered', 'cancelled')),
    currency     CHAR(3)     NOT NULL DEFAULT 'USD',
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_lines (
    line_id     UUID          PRIMARY KEY,
    order_id    UUID          NOT NULL REFERENCES sales_orders (order_id) ON DELETE CASCADE,
    sku         VARCHAR(20)   NOT NULL REFERENCES products (sku),
    qty         INTEGER       NOT NULL CHECK (qty > 0),
    unit_price  NUMERIC(12,2) NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Used by the batch extraction (WHERE updated_at > last run)
CREATE INDEX ON customers (updated_at);
CREATE INDEX ON products (updated_at);
CREATE INDEX ON sales_orders (updated_at);
CREATE INDEX ON order_lines (updated_at);
