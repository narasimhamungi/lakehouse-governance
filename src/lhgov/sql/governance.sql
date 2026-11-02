-- Governance schema: dataset catalog, data-quality run log, quarantine,
-- lineage, entitlement catalog and the access audit log.
-- Lives in the same database as marketdata-lakehouse's gold tables.

CREATE SCHEMA IF NOT EXISTS governance;

-- One row per governed dataset: its layer, key and promised column types.
CREATE TABLE IF NOT EXISTS governance.dataset (
    dataset_id     TEXT PRIMARY KEY,                -- e.g. 'bronze.yfinance_prices'
    layer          TEXT NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
    source_id      TEXT,
    primary_key    TEXT[] NOT NULL,
    contract       JSONB NOT NULL,                  -- column -> type family
    rule_set_hash  TEXT NOT NULL,
    registered_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per gate run over one partition.
CREATE TABLE IF NOT EXISTS governance.dq_run (
    run_id            UUID PRIMARY KEY,
    dataset_id        TEXT NOT NULL,
    partition_key     TEXT NOT NULL,                -- 'ingest_date=2026-10-28'
    mode              TEXT NOT NULL CHECK (mode IN ('gate', 'audit', 'passthrough')),
    started_at        TIMESTAMPTZ NOT NULL,
    finished_at       TIMESTAMPTZ,
    status            TEXT NOT NULL CHECK (status IN
                        ('running', 'published', 'published_with_quarantine', 'passed',
                         'passed_with_findings', 'blocked', 'error')),
    rows_in           INTEGER,
    rows_published    INTEGER,
    rows_quarantined  INTEGER,
    rows_dropped      INTEGER,                      -- exact duplicates collapsed
    series_in         INTEGER,
    rule_set_hash     TEXT NOT NULL,
    code_version      TEXT,
    block_reasons     TEXT[]
);
CREATE INDEX IF NOT EXISTS ix_dq_run_dataset ON governance.dq_run (dataset_id, partition_key);

-- One row per rule per run: the pass rate every downstream reader can query.
CREATE TABLE IF NOT EXISTS governance.dq_result (
    run_id        UUID NOT NULL REFERENCES governance.dq_run(run_id) ON DELETE CASCADE,
    rule_id       TEXT NOT NULL,
    kind          TEXT NOT NULL,
    severity      TEXT NOT NULL CHECK (severity IN ('warn', 'quarantine', 'fail')),
    rows_checked  INTEGER NOT NULL,
    rows_failed   INTEGER NOT NULL,
    pass_rate     NUMERIC(9, 6) NOT NULL,
    outcome       TEXT NOT NULL CHECK (outcome IN ('pass', 'warned', 'quarantined', 'blocked', 'not_run')),
    detail        TEXT,
    findings      JSONB,
    PRIMARY KEY (run_id, rule_id)
);

-- Rows held back from publication, with the rules they broke.
CREATE TABLE IF NOT EXISTS governance.quarantine (
    quarantine_id    BIGSERIAL PRIMARY KEY,
    run_id           UUID NOT NULL REFERENCES governance.dq_run(run_id) ON DELETE CASCADE,
    dataset_id       TEXT NOT NULL,
    partition_key    TEXT NOT NULL,
    row_key          TEXT NOT NULL,
    rule_ids         TEXT[] NOT NULL,
    payload          JSONB NOT NULL,
    quarantined_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    status           TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'released', 'discarded')),
    resolved_at      TIMESTAMPTZ,
    resolution_note  TEXT,
    UNIQUE (run_id, row_key)
);
CREATE INDEX IF NOT EXISTS ix_quarantine_open ON governance.quarantine (dataset_id, status);

-- Lineage: one run per job execution, one edge per dataset it read and wrote.
CREATE TABLE IF NOT EXISTS governance.lineage_run (
    run_id        UUID PRIMARY KEY,
    job_name      TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT NOT NULL DEFAULT 'running',
    code_version  TEXT,
    parameters    JSONB
);

CREATE TABLE IF NOT EXISTS governance.lineage_edge (
    run_id            UUID NOT NULL REFERENCES governance.lineage_run(run_id) ON DELETE CASCADE,
    source_id         TEXT,                          -- refdata.source the data originated from
    input_dataset     TEXT NOT NULL,
    output_dataset    TEXT NOT NULL,
    input_partition   TEXT,
    output_partition  TEXT,
    rows_in           INTEGER,
    rows_out          INTEGER,
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, input_dataset, output_dataset)
);

-- Entitlement catalog (the policy file is the source of truth; these tables
-- mirror it so the current grants can be queried and audited in SQL).
CREATE TABLE IF NOT EXISTS governance.ent_role (
    role_name    TEXT PRIMARY KEY,
    pg_role      TEXT NOT NULL UNIQUE,
    description  TEXT
);

CREATE TABLE IF NOT EXISTS governance.ent_policy (
    role_name   TEXT NOT NULL REFERENCES governance.ent_role(role_name) ON DELETE CASCADE,
    dataset_id  TEXT NOT NULL,
    columns     TEXT[] NOT NULL,
    row_filter  TEXT,
    view_name   TEXT NOT NULL,
    PRIMARY KEY (role_name, dataset_id)
);

CREATE TABLE IF NOT EXISTS governance.ent_principal (
    principal  TEXT PRIMARY KEY,
    role_name  TEXT NOT NULL REFERENCES governance.ent_role(role_name) ON DELETE CASCADE,
    active     BOOLEAN NOT NULL DEFAULT TRUE
);

-- Every read through the gateway, allowed or denied. Append-only.
CREATE TABLE IF NOT EXISTS governance.access_audit (
    audit_id           BIGSERIAL PRIMARY KEY,
    at                 TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    principal          TEXT NOT NULL,
    role_name          TEXT,
    dataset_id         TEXT,
    columns_requested  TEXT[],
    decision           TEXT NOT NULL CHECK (decision IN ('allowed', 'denied')),
    rows_returned      INTEGER,
    reason             TEXT,
    query_fingerprint  TEXT
);

CREATE OR REPLACE FUNCTION governance.forbid_audit_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'governance.access_audit is append-only (% blocked)', TG_OP;
END;
$$;

DROP TRIGGER IF EXISTS trg_access_audit_append_only ON governance.access_audit;
CREATE TRIGGER trg_access_audit_append_only
    BEFORE UPDATE OR DELETE ON governance.access_audit
    FOR EACH ROW EXECUTE FUNCTION governance.forbid_audit_mutation();

-- Latest result per dataset, the view a dashboard or the serving layer reads.
CREATE OR REPLACE VIEW governance.v_dq_latest AS
SELECT DISTINCT ON (r.dataset_id)
       r.dataset_id, r.partition_key, r.run_id, r.status, r.finished_at,
       r.rows_in, r.rows_published, r.rows_quarantined,
       CASE WHEN r.rows_in > 0 THEN round(r.rows_published::numeric / r.rows_in, 6) END AS publish_rate
FROM governance.dq_run r
WHERE r.status <> 'running'
ORDER BY r.dataset_id, r.finished_at DESC;
