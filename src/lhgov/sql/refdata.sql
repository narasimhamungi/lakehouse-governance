-- Reference data: the metadata dimensions every dataset is described by.
-- Validity periods are half-open: a row is in effect on day d when
-- valid_from <= d AND (valid_to IS NULL OR d < valid_to).

CREATE SCHEMA IF NOT EXISTS refdata;
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE IF NOT EXISTS refdata.country (
    iso2      CHAR(2) PRIMARY KEY,
    iso3      CHAR(3) NOT NULL UNIQUE,
    name      TEXT NOT NULL,
    region    TEXT,
    currency  CHAR(3)
);

CREATE TABLE IF NOT EXISTS refdata.source (
    source_id         TEXT PRIMARY KEY,
    name              TEXT NOT NULL,
    provider          TEXT NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN ('vendor', 'public', 'regulatory', 'synthetic', 'internal')),
    licence           TEXT,
    update_frequency  TEXT,
    typical_latency   TEXT,
    url               TEXT,
    is_synthetic      BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS refdata.theme (
    theme_id         TEXT PRIMARY KEY,
    name             TEXT NOT NULL,
    parent_theme_id  TEXT REFERENCES refdata.theme(theme_id),
    description      TEXT
);

-- Instrument master, SCD Type 2. instrument_id is the stable identifier
-- (a FIGI where one exists); tickers live in ticker_map because a ticker is
-- a label that changes and gets reused, not an identity.
CREATE TABLE IF NOT EXISTS refdata.instrument (
    instrument_key   BIGSERIAL PRIMARY KEY,
    instrument_id    TEXT NOT NULL,
    name             TEXT,
    instrument_type  TEXT,
    exchange_mic     TEXT,
    country_iso2     CHAR(2) REFERENCES refdata.country(iso2),
    currency         CHAR(3),
    sector           TEXT,
    attr_hash        TEXT NOT NULL,
    valid_from       DATE NOT NULL,
    valid_to         DATE,
    is_current       BOOLEAN NOT NULL,
    source_id        TEXT REFERENCES refdata.source(source_id),
    CHECK (valid_to IS NULL OR valid_to > valid_from),
    CHECK (is_current = (valid_to IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_instrument_current
    ON refdata.instrument (instrument_id) WHERE is_current;
CREATE UNIQUE INDEX IF NOT EXISTS ux_instrument_from
    ON refdata.instrument (instrument_id, valid_from);

-- Ticker -> instrument, with validity. The exclusion constraint makes it
-- impossible for one ticker to point at two instruments on the same day.
CREATE TABLE IF NOT EXISTS refdata.ticker_map (
    ticker         TEXT NOT NULL,
    instrument_id  TEXT NOT NULL,
    valid_from     DATE NOT NULL,
    valid_to       DATE,
    source_id      TEXT REFERENCES refdata.source(source_id),
    PRIMARY KEY (ticker, valid_from),
    CHECK (valid_to IS NULL OR valid_to > valid_from)
);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ticker_map_no_overlap') THEN
        ALTER TABLE refdata.ticker_map ADD CONSTRAINT ticker_map_no_overlap
            EXCLUDE USING gist (ticker WITH =, daterange(valid_from, valid_to, '[)') WITH &&);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ticker_map_one_ticker_per_instrument') THEN
        ALTER TABLE refdata.ticker_map ADD CONSTRAINT ticker_map_one_ticker_per_instrument
            EXCLUDE USING gist (instrument_id WITH =, daterange(valid_from, valid_to, '[)') WITH &&);
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS refdata.instrument_theme (
    instrument_id  TEXT NOT NULL,
    theme_id       TEXT NOT NULL REFERENCES refdata.theme(theme_id),
    valid_from     DATE NOT NULL,
    valid_to       DATE,
    note           TEXT,
    PRIMARY KEY (instrument_id, theme_id, valid_from)
);

-- Point-in-time helpers.
CREATE OR REPLACE FUNCTION refdata.resolve_ticker(p_ticker TEXT, p_on DATE)
RETURNS TEXT LANGUAGE sql STABLE AS $$
    SELECT instrument_id FROM refdata.ticker_map
    WHERE ticker = p_ticker AND valid_from <= p_on AND (valid_to IS NULL OR p_on < valid_to)
$$;

CREATE OR REPLACE VIEW refdata.v_instrument_current AS
SELECT i.instrument_id, i.name, i.instrument_type, i.exchange_mic, i.country_iso2,
       c.name AS country_name, i.currency, i.sector, i.valid_from,
       t.ticker AS current_ticker
FROM refdata.instrument i
LEFT JOIN refdata.country c ON c.iso2 = i.country_iso2
LEFT JOIN refdata.ticker_map t ON t.instrument_id = i.instrument_id AND t.valid_to IS NULL
WHERE i.is_current;
