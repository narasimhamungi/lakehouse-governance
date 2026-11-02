-- DEMO AND TESTS ONLY. A copy of the marketdata-lakehouse gold tables that
-- the entitlement policy reads (columns as in that repo's src/model/schema.sql),
-- so `lhgov demo` and the test suite can run without a lakehouse database.
-- Never applied to the real marketdata_lakehouse database.

CREATE TABLE IF NOT EXISTS public.dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    month_name TEXT NOT NULL,
    day SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    day_name TEXT NOT NULL,
    is_weekday BOOLEAN NOT NULL,
    is_trading_day BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS public.dim_security (
    security_key SERIAL PRIMARY KEY,
    ticker TEXT NOT NULL,
    company_name TEXT,
    gics_sector TEXT,
    gics_sub_industry TEXT,
    figi TEXT,
    effective_from DATE NOT NULL,
    effective_to DATE,
    is_current BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS public.fact_price_daily_consensus (
    security_key INTEGER NOT NULL REFERENCES public.dim_security(security_key),
    date_key INTEGER NOT NULL REFERENCES public.dim_date(date_key),
    adj_close NUMERIC(18, 6) NOT NULL,
    primary_source TEXT NOT NULL,
    sources_available TEXT[] NOT NULL,
    pct_diff NUMERIC(9, 6),
    reconciliation_flag TEXT NOT NULL,
    PRIMARY KEY (security_key, date_key)
);

CREATE TABLE IF NOT EXISTS public.fact_macro_rate (
    date_key INTEGER NOT NULL REFERENCES public.dim_date(date_key),
    series_id TEXT NOT NULL,
    value NUMERIC(18, 6) NOT NULL,
    PRIMARY KEY (date_key, series_id)
);
