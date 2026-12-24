# VariantVault

A local-first, containerized genomic variant and biomedical literature lakehouse built with a Medallion architecture (Bronze → Raw → Silver → Gold).

## Overview

Clinical genomic APIs like NCBI ClinVar and PubMed return deeply nested JSON payloads that can change shape over time and are rate-limited. **VariantVault** automates idempotent daily ingestion of ClinVar variant summaries and PubMed citation metadata into S3-compatible Bronze storage, loads raw `JSONB` records into PostgreSQL, transforms them into a tested star schema with dbt Core, and orchestrates the full pipeline with Dagster and GitHub Actions CI.

## Architecture

```mermaid
flowchart LR
    A["NCBI E-utilities<br/>(ClinVar & PubMed)"] --> B["Python Extractors<br/>(tenacity + rate limits)"]
    B --> C["RustFS (S3 Bronze)<br/>dt=YYYY-MM-DD/*.json"]
    B --> D["Postgres meta.ingestion_runs<br/>(SHA-256 idempotency)"]
    C --> E["Postgres raw<br/>(JSONB, 1 row/record)"]
    E --> F["dbt Silver Views<br/>(typed & deduplicated)"]
    F --> G["dbt Gold Star Schema<br/>(dim_genes, dim_diseases,<br/>fact_variant_annotations)"]
    H["Dagster<br/>(partitions + RetryPolicy)"] -. orchestrates .-> B
    H -. orchestrates .-> E
    H -. orchestrates .-> F
    I["GitHub Actions CI<br/>(ruff, pytest, dbt parse)"] -. guards .-> G
```

### dbt Lineage Graph
![dbt Lineage Graph](docs/images/dbt_Docs_lineage_graph.png)

### Dagster Global Asset Lineage
![Dagster Lineage Graph](docs/images/Dagster_Global_Asset_Lineage_graph.png)

## Quickstart

```bash
cp .env.example .env
# Edit .env to set local passwords and a valid NCBI_EMAIL

docker compose up -d
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

set -a && source .env && set +a
dagster dev -m orchestration.definitions
```

- **Dagster UI:** `http://localhost:3000` (select a date partition on `clinvar_bronze` / `pubmed_bronze` and click **Materialize** to run end-to-end)
- **RustFS Web Console:** `http://localhost:9001` (sign in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`)
- **PostgreSQL:** `localhost:5432` (database `variantvault`, schemas `meta`, `raw`, `silver`, `gold`)

## Design Decisions & Trade-offs

| Choice | Why it fits VariantVault | Trade-off |
| --- | --- | --- |
| **RustFS (S3-compatible Bronze)** | Open-source (Apache-2.0) drop-in for AWS S3 to decouple cheap, immutable raw extracts from the relational DB. Swapped in for MinIO after MinIO restricted public container images. | Adds a second container to manage locally. |
| **PostgreSQL 16 + `JSONB`** | ACID transactions, `ON CONFLICT` upserts, window functions, and native `JSONB` unpacking with zero cloud cost. | Less suited for petabyte-scale columnar analytics than DuckDB/Snowflake/BigQuery. |
| **dbt Core** | Version-controlled SQL models with `ref()` lineage, staging views for cheap iteration, Gold tables for fast reads, and post-build data quality tests. | Adds a build/parse step and Jinja templating overhead. |
| **Dagster (`dagster-dbt`)** | Asset-based orchestration with daily partitions, step-level `RetryPolicy` (layered on top of `tenacity` HTTP retries), and automatic Python → dbt lineage. | Heavier local dev server footprint than a simple cron script. |

### SHA-256 Idempotency
Before uploading to Bronze, each extractor serializes the full API response deterministically (`json.dumps(..., sort_keys=True)`) and computes a **SHA-256 checksum of the entire raw payload** per `(source_name, partition_date)`. It checks `meta.ingestion_runs` (enforced by `UNIQUE (source_name, partition_date, sha256_checksum)`) and skips the upload cleanly if that exact payload has already succeeded for that date—preventing duplicate Bronze objects and redundant downstream processing.

### Insulating Gold from Schema Drift
**Schema drift** happens when an upstream API renames, removes, or changes the type of a JSON field (for example, ClinVar renamed `clinical_significance` → `germline_classification`). Because Bronze and `raw` store untouched JSON, upstream changes never break ingestion or lose history. Only the **Silver** staging views unpack JSON paths (`payload -> 'germline_classification' ->> 'description'`), so adapting to a renamed field is a single-line change in `stg_clinvar_variants.sql` while Gold marts and analytical queries stay untouched.

## Benchmarks & Data Quality

### Query Optimization (`EXPLAIN (ANALYZE, BUFFERS)`)
Analytical queries live in [docs/benchmarks.sql](docs/benchmarks.sql) with full notes in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

I added B-tree indexes on `gold.fact_variant_annotations` foreign keys (`gene_id`, `disease_id`) via dbt `post-hook` in [dbt/dbt_project.yml](dbt/dbt_project.yml). On the current 152-row table (~4 cached 8 KB pages), PostgreSQL's planner rightly kept `Seq Scan` + `Hash Join` (`0.5 ms` → `0.68 ms`), since sequential reads beat index lookups at small scale.

However, `EXPLAIN (ANALYZE, BUFFERS)` exposed the **real bottleneck** in Query 2 (`76.0 ms`): joining `dim_genes` to `fact_variant_annotations` *before* matching PubMed titles with `ILIKE` caused a fan-out `Nested Loop Left Join` that evaluated and discarded `21,115` pairs. Rewriting Query 2 to **pre-aggregate both sides in CTEs before joining** delivered an **~11× speedup**:

| Metric (Query 2) | Before (fan-out join) | After (pre-aggregated CTEs) | Improvement |
| --- | ---: | ---: | ---: |
| Total execution time | `76.0 ms` | `~7 ms` | **~11× faster** |
| Nested Loop Left Join | `68.6 ms` | `6.7 ms` | **~10× faster** |
| Rows removed by `ILIKE` filter | `21,115` | `1,006` | **~21× fewer checks** |
| Rows emitted by join | `1,836` | `41` | **~45× smaller** |

*(I intentionally skipped indexing `clinical_significance` because `ILIKE '%...%'` leading wildcards cannot use a standard B-tree or Hash index, and the column has low cardinality.)*

### Data Quality & CI
- **dbt schema tests (`staging/schema.yml` & `marts/schema.yml`):** `unique` and `not_null` on all primary keys (`uid`, `gene_id`, `disease_id`), plus `relationships` foreign-key tests from `gold.fact_variant_annotations` to `gold.dim_genes` and `gold.dim_diseases`.
- **Custom genomic domain test:** Singular SQL test [dbt/tests/invalid_gene_start_stop.sql](dbt/tests/invalid_gene_start_stop.sql) verifies ClinVar genomic coordinates are positive and `start <= stop`.
- **Unit tests (`tests/test_ingestion.py`):** 9 offline `pytest` tests covering SHA-256 determinism, S3 key formatting, deduplication, API error handling, multi-batch merging, `params["db"]` correctness, idempotent skips, and upload failure logging.
- **GitHub Actions CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)):** Runs `ruff check .`, `ruff format --check .`, `pytest -v`, and `dbt parse --profiles-dir .` on every push and pull request.
