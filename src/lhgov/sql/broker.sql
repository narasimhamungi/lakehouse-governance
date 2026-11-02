-- Published quotes from the synthetic broker-style feed (see
-- lhgov.adapters.synthetic_broker). Synthetic data only.

CREATE SCHEMA IF NOT EXISTS broker;

CREATE TABLE IF NOT EXISTS broker.quote (
    msg_id         TEXT PRIMARY KEY,
    venue          TEXT NOT NULL,
    seq_no         BIGINT NOT NULL,
    instrument_id  TEXT NOT NULL,
    tenor          TEXT,
    quote_ts       TIMESTAMPTZ NOT NULL,
    bid_px         NUMERIC(12, 6),
    ask_px         NUMERIC(12, 6),
    mid_px         NUMERIC(12, 6),
    bid_yld        NUMERIC(9, 6),
    ask_yld        NUMERIC(9, 6),
    bid_size       NUMERIC(14, 2),
    ask_size       NUMERIC(14, 2),
    condition      TEXT,
    run_id         UUID
);
CREATE INDEX IF NOT EXISTS ix_broker_quote_instr_ts ON broker.quote (instrument_id, quote_ts);
