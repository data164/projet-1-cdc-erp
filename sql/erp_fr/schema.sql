-- ERP France (legacy): French names, EUR, order date stored as text 'DD/MM/YYYY',
-- business codes as keys (CLI-000042, CMD-000123).
-- date_modif is set by the application, not by a trigger: a bulk update can forget it.

CREATE TABLE clients (
    code_client     VARCHAR(12) PRIMARY KEY,          -- CLI-000042
    raison_sociale  TEXT        NOT NULL,
    ville           TEXT,
    pays            CHAR(2)     NOT NULL DEFAULT 'FR',
    date_creation   TIMESTAMPTZ NOT NULL DEFAULT now(),
    date_modif      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE produits (
    ref_produit       VARCHAR(20)   PRIMARY KEY,      -- DJ-DISJ-16A
    libelle           TEXT          NOT NULL,
    famille           TEXT,
    prix_unitaire_ht  NUMERIC(12,2) NOT NULL CHECK (prix_unitaire_ht >= 0),
    date_modif        TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE commandes (
    num_commande   VARCHAR(12) PRIMARY KEY,           -- CMD-000123
    code_client    VARCHAR(12) NOT NULL REFERENCES clients (code_client),
    date_commande  VARCHAR(10) NOT NULL,              -- 'DD/MM/YYYY' (legacy text field)
    statut         TEXT        NOT NULL CHECK (statut IN ('EN_COURS', 'EXPEDIEE', 'LIVREE', 'ANNULEE')),
    devise         CHAR(3)     NOT NULL DEFAULT 'EUR',
    date_modif     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE lignes_commande (
    num_commande      VARCHAR(12)   NOT NULL REFERENCES commandes (num_commande) ON DELETE CASCADE,
    num_ligne         SMALLINT      NOT NULL,
    ref_produit       VARCHAR(20)   NOT NULL REFERENCES produits (ref_produit),
    quantite          INTEGER       NOT NULL CHECK (quantite > 0),
    prix_unitaire_ht  NUMERIC(12,2) NOT NULL,
    date_modif        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (num_commande, num_ligne)
);

-- Used by the batch extraction (WHERE date_modif > last run)
CREATE INDEX ON clients (date_modif);
CREATE INDEX ON produits (date_modif);
CREATE INDEX ON commandes (date_modif);
CREATE INDEX ON lignes_commande (date_modif);
