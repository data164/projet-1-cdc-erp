-- ERP Germany: German names, EUR, numeric keys, one-letter status codes,
-- prices stored as text with a decimal comma ('1234,56').
-- geaendert_am is set by the application, not by a trigger: a bulk update can forget it.

CREATE TABLE kunden (
    kundennr      INTEGER     PRIMARY KEY,
    firmenname    TEXT        NOT NULL,
    ort           TEXT,
    land          CHAR(2)     NOT NULL DEFAULT 'DE',
    angelegt_am   TIMESTAMPTZ NOT NULL DEFAULT now(),
    geaendert_am  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE produkte (
    artikelnr     VARCHAR(20) PRIMARY KEY,            -- 4711-016
    bezeichnung   TEXT        NOT NULL,
    warengruppe   TEXT,
    listenpreis   TEXT        NOT NULL,               -- '12,50' EUR (legacy text, decimal comma)
    geaendert_am  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE auftraege (
    auftragsnr     BIGINT      PRIMARY KEY,
    kundennr       INTEGER     NOT NULL REFERENCES kunden (kundennr),
    auftragsdatum  DATE        NOT NULL,
    status         CHAR(1)     NOT NULL CHECK (status IN ('O', 'V', 'G', 'S')),  -- offen, versandt, geliefert, storniert
    waehrung       CHAR(3)     NOT NULL DEFAULT 'EUR',
    geaendert_am   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE auftragspositionen (
    auftragsnr    BIGINT      NOT NULL REFERENCES auftraege (auftragsnr) ON DELETE CASCADE,
    position      SMALLINT    NOT NULL,
    artikelnr     VARCHAR(20) NOT NULL REFERENCES produkte (artikelnr),
    menge         INTEGER     NOT NULL CHECK (menge > 0),
    einzelpreis   TEXT        NOT NULL,               -- '12,50' EUR (legacy text, decimal comma)
    geaendert_am  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (auftragsnr, position)
);

-- Used by the batch extraction (WHERE geaendert_am > last run)
CREATE INDEX ON kunden (geaendert_am);
CREATE INDEX ON produkte (geaendert_am);
CREATE INDEX ON auftraege (geaendert_am);
CREATE INDEX ON auftragspositionen (geaendert_am);
