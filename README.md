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
Analytical queries live in [docs/benchmarks.sql](docs/benchmarks.sql) with full Phase 1 & Phase 2 notes in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

I added B-tree indexes on `gold.fact_variant_annotations` foreign keys (`gene_id`, `disease_id`) via dbt `post-hook` in [dbt/dbt_project.yml](dbt/dbt_project.yml). Even after scaling to a 12-gene oncology panel (**12,000 variants**, **7,759 genes**, **102 diseases**, **8,432 PubMed articles**), `fact_variant_annotations` is only ~256 cached pages (~2 MB), so PostgreSQL rightly kept `Seq Scan` + `Hash Join` for Queries 1 & 3 (`13.5 ms` and `8.4 ms`). *(I intentionally skipped indexing `clinical_significance` because leading-wildcard `ILIKE '%...%'` cannot use B-tree/Hash indexes and cardinality is low.)*

Profiling Query 2 uncovered **two progressive bottlenecks** as the dataset scaled:
1. **Phase 1 (152 variants):** Pre-aggregating `variant_counts` and `pubmed_counts` in separate CTEs before joining cut Query 2 from **`76.0 ms` → `~7 ms` (~11× faster)** by dropping discarded `ILIKE` pairs from `21,115` to `1,006`.
2. **Phase 2 (12,000 variants):** At 7,759 genes × 8,432 articles, the `ILIKE` `Nested Loop Left Join` exploded to **65.4M** comparisons (**`143.4 s`**). Replacing it with tokenized exact-word matching (`regexp_split_to_table`) enabled a **`Merge Left Join`**, cutting runtime to **`675 ms` (~212× faster)** and eliminating **5,905 false-positive substring matches** (e.g., `"ATM"` in `"treatment"`):

| Metric (Query 2 @ 12K variants) | Before (`ILIKE` Nested Loop) | After (Tokenized `Merge Left Join`) | Improvement |
| --- | ---: | ---: | ---: |
| Total execution time | `143,350.4 ms` (2m 23s) | **`675.0 ms`** (0.67s) | **~212× faster** |
| Join algorithm | `Nested Loop Left Join` | `Merge Left Join` (`=`) | Eliminated O(G × P) join |
| Rows removed by join filter | `65,415,487` | **`0`** | **100% eliminated** |
| Rows emitted by join | `15,986` | `10,081` | **5,905 false positives removed** |

Scaling to 12,000 variants also triggered `unique_dim_genes_gene_id` (17 duplicate `gene_id`s from `SELECT DISTINCT` across inconsistent `strand`/`chromosome` values). Updating [dbt/models/marts/dim_genes.sql](dbt/models/marts/dim_genes.sql) to deduplicate strictly by `gene_id` with `ROW_NUMBER()` fixed the grain bug cleanly.

### Data Quality & CI
- **dbt schema tests (`staging/schema.yml` & `marts/schema.yml`):** `unique` and `not_null` on all primary keys (`uid`, `gene_id`, `disease_id`), plus `relationships` foreign-key tests from `gold.fact_variant_annotations` to `gold.dim_genes` and `gold.dim_diseases`.
- **Custom genomic domain test:** Singular SQL test [dbt/tests/invalid_gene_start_stop.sql](dbt/tests/invalid_gene_start_stop.sql) verifies ClinVar genomic coordinates are positive and `start <= stop`.
- **Unit tests (`tests/test_ingestion.py`):** 9 offline `pytest` tests covering SHA-256 determinism, S3 key formatting, deduplication, API error handling, multi-batch merging, `params["db"]` correctness, idempotent skips, and upload failure logging.
- **GitHub Actions CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)):** Runs `ruff check .`, `ruff format --check .`, `pytest -v`, and `dbt parse --profiles-dir .` on every push and pull request.
