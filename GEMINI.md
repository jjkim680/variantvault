# VariantVault — Project Guidelines

## Overview
VariantVault is a local-first, containerized genomic variant and literature lakehouse. It ingests ClinVar variant summaries and PubMed citation metadata via NCBI E-utilities into a Medallion architecture (Bronze -> Silver -> Gold).

## AI Collaboration & Learning Mode
This is a portfolio project built to learn production data engineering. Follow this split unless I explicitly ask otherwise:

- **Write outright (Boilerplate & Glue):**
  - Infrastructure & config files (`docker-compose.yml`, `pyproject.toml`, `.env.example`, GitHub Actions YAML)
  - Pure plumbing modules (`src/variantvault/config.py`, `src/variantvault/storage.py`)
  - Repetitive test fixtures and formatting fixes
- **Scaffold & Coach only (Core Data Engineering):**
  - Idempotency, checksums, and conflict handling (`src/variantvault/audit.py`)
  - API pagination, rate-limiting, and parsing (`src/variantvault/ingestion/clinvar.py`, `pubmed.py`)
  - Week 2 dbt staging/mart SQL models, grain decisions, and custom data quality tests
  - Week 3 Dagster asset graphs, partitions, and retry policies
  - Week 4 analytical queries and `EXPLAIN ANALYZE` tuning
- **How to coach:** For core files, provide only class/function signatures, type hints, and concise `# TODO` comments—do not write the full implementation. When I ask for a review, critique my code for silent data bugs (fan-out joins, `NULL` keys, duplicate rows, failed-run retries) and explain the trade-off behind any suggested change.

## Tech Stack
- **Infrastructure:** Docker Compose (PostgreSQL 16, S3-compatible Bronze object store)
- **Ingestion (Week 1):** Python 3.11+, `requests`, `boto3`, `psycopg`, `pydantic-settings`, `tenacity`
- **Transformation (Week 2):** dbt Core (`dbt-postgres`)
- **Orchestration & CI (Week 3):** Dagster (`dagster-dbt`), `pytest`, `ruff`, GitHub Actions

## Repository Layout
- `src/variantvault/` — Core Python package (`config.py`, `storage.py`, `audit.py`, `ingestion/`)
- `infra/postgres/init.sql` — Initial schemas (`meta`, `raw`, `silver`, `gold`) and `meta.ingestion_runs`
- `dbt/` — Week 2 dbt models and tests
- `orchestration/` — Week 3 Dagster assets and schedules
- `tests/` — `pytest` unit and integration tests
- `docs/ROADMAP.md` — 4-week milestone plan and exit criteria

## Engineering Standards
- **Secrets:** Never hardcode credentials or commit `.env`. Load all configuration via `src/variantvault/config.py`.
- **Idempotency:** Every ingestion script must compute a SHA-256 checksum of the raw payload and check `meta.ingestion_runs` before writing. Re-running on the same day with identical data must skip cleanly and create zero duplicates.
- **Bronze Storage:** Land untouched raw extracts under `s3://bronze/<source>/dt=YYYY-MM-DD/<filename>`.
- **NCBI Rate Limits:** Respect NCBI E-utilities rate limits (max 3 requests/sec without an API key, 10/sec with `NCBI_API_KEY`) and always pass `NCBI_EMAIL`.
- **Code Quality:** Use type hints on all functions, keep modules small and testable, and format/lint with `ruff`.
- **No Raw Data in Git:** Never commit `.vcf`, `.tsv`, `.xml`, `.json` extracts, or local database files.

## Current Milestone: Week 1
- **Goal:** Working Docker Compose stack (Postgres + S3-compatible Bronze store) and idempotent ClinVar + PubMed extractors landing raw data in Bronze with checksum logging in `meta.ingestion_runs`.
- **Exit Criteria:** Running the ingestion script twice on the same day produces zero duplicate records and logs a clean checksum match.