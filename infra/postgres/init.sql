CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS meta.ingestion_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    source_name     TEXT NOT NULL,              -- e.g., 'clinvar', 'pubmed'
    partition_date  DATE NOT NULL,              -- e.g., '2026-12-14'
    object_key      TEXT NOT NULL,              -- e.g., 'clinvar/dt=2026-12-14/variants.json'
    sha256_checksum CHAR(64) NOT NULL,
    row_count       INTEGER NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('started', 'succeeded', 'skipped', 'failed')),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at     TIMESTAMPTZ,
    error_message   TEXT,
    UNIQUE (source_name, partition_date, sha256_checksum)
);

CREATE TABLE IF NOT EXISTS raw.clinvar_variants (
    uid             TEXT NOT NULL,
    partition_date  DATE NOT NULL,              -- e.g., '2026-12-14'
    object_key      TEXT NOT NULL,              
    payload         JSONB NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (uid, partition_date)
);

CREATE TABLE IF NOT EXISTS raw.pubmed_articles (
    uid             TEXT NOT NULL,
    partition_date  DATE NOT NULL,              -- e.g., '2026-12-14'
    object_key      TEXT NOT NULL,              
    payload         JSONB NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (uid, partition_date)
);
