# VariantVault Roadmap

# 4 week plan
This 4-week plan takes the genomic variant pipeline from a blank repository to a containerized, tested, and documented portfolio project. It is scoped for roughly 8 to 12 hours of focused work per week.

| Week       | Milestone                                    | Core Stack                                | Primary Deliverable                                                                  |
| ---------- | -------------------------------------------- | ----------------------------------------- | ------------------------------------------------------------------------------------ |
| **Week 1** | Infrastructure & Raw Ingestion (Bronze)      | Docker Compose, MinIO, Python, PostgreSQL | Idempotent ingestion scripts landing raw ClinVar and PubMed data in MinIO            |
| **Week 2** | Transformation & Data Modeling (Silver/Gold) | dbt Core, PostgreSQL (or DuckDB), SQL     | Normalized star schema (`dim_genes`, `dim_diseases`, `fact_variants`) with dbt tests |
| **Week 3** | Orchestration, Lineage & Reliability         | Dagster, pytest, GitHub Actions           | Unified Dagster asset graph with automated retries, backfills, and CI checks         |
| **Week 4** | Benchmarking, Docs & Portfolio Polish        | dbt Docs, Mermaid.js, Markdown            | Architecture diagrams, query benchmarks, and a recruiter-ready `README.md`           |

---

## Week 1: Infrastructure & Idempotent Ingestion (Bronze Layer)

Focus on reproducibility first. Production genomics pipelines fail when environments drift, so start by pinning every dependency and container image version.

* **Spin up the local stack:** Write a `docker-compose.yml` running **MinIO** (S3-compatible object storage), **PostgreSQL**, and your Python workspace. Store all credentials in a `.env` file excluded by `.gitignore`.
* **Build the ClinVar & PubMed extractors:** Write modular Python scripts to pull a bounded subset of ClinVar variant summaries (for example, specific chromosomes or pathogenic cancer genes) alongside PubMed citation metadata via NCBI E-utilities.
* **Land raw data in Bronze:** Save raw XML, JSON, or TSV extracts into MinIO partitioned by ingestion date (e.g., `s3://bronze/clinvar/dt=2026-11-19/`).
* **Enforce traceability:** Log basic run metadata (start/end timestamps, row counts, and SHA-256 file checksums) into a PostgreSQL audit table so every ingestion run is traceable and idempotent.

**Exit Criteria:** Running your ingestion script twice on the same day produces zero duplicate records and logs a clean checksum match.

---

## Week 2: Data Modeling & Quality Testing (Silver & Gold Layers)

With raw data landing reliably, load it into PostgreSQL (or query Parquet directly via DuckDB) and use **dbt Core** to build a layered transformation workflow.

* **Staging (Silver) models:** Materialize staging models as views to keep rebuilds fast. Clean column names, cast data types, normalize genomic coordinates, and parse nested clinical significance fields.
* **Marts (Gold) models:** Materialize final analytical models as tables optimized for querying. Build a clean star schema:
	* `dim_genes` (gene symbols, HGNC IDs, chromosome locations)
	* `dim_diseases` (standardized condition names and MedGen/OMIM IDs)
	* `fact_variant_annotations` (variant IDs, clinical significance, review status, allele frequencies, and citation counts)


* **Automated data quality tests:** Add dbt schema tests (`unique`, `not_null`, `relationships`) on all primary and foreign keys, plus custom singular SQL tests for domain rules (such as verifying that genomic start positions are strictly positive and never exceed end positions).

**Exit Criteria:** `dbt build` runs cleanly from scratch, passes 100% of schema and domain tests, and populates your Gold tables.

---

## Week 3: Orchestration, Asset Lineage & CI/CD

Move from manually running scripts to an automated, observable system by wrapping your Python extractors and dbt models in **Dagster**.

* **Unify the asset graph:** Define your Python ingestion scripts as Dagster assets and load your dbt project using `dagster-dbt` so both raw ingestion and SQL transformations appear in a single dependency graph.
* **Add partitions and retries:** Partition your ingestion assets by date or chromosome so you can backfill a single failed slice without reprocessing the entire dataset. Configure retry policies for flaky external API calls.
* **Set up CI with GitHub Actions:** Add a lightweight workflow that runs `pytest` on your Python parsing logic, lints your SQL/Python code, and validates your dbt project syntax on every pull request.

**Exit Criteria:** Clicking "Materialize all" in the Dagster UI executes the entire pipeline end-to-end, from API fetch to tested Gold tables.

---

## Week 4: Benchmarking, Documentation & Portfolio Polish

Treat documentation as a core engineering deliverable. Hiring managers rarely clone and run a repo on first glance; they judge your engineering depth by how clearly you explain your design decisions.

* **Generate lineage docs:** Compile and host (or screenshot) the auto-generated `dbt docs` site and the Dagster asset graph to visually prove end-to-end data lineage.
* **Run query & I/O benchmarks:** Write 3 to 5 realistic analytical queries (for example, ranking genes by pathogenic variant density or tracking conflicting clinical interpretations over time). Document `EXPLAIN ANALYZE` results before and after adding indexes or partitioning.
* **Write a production-grade `README.md`:** Include a Mermaid.js architecture diagram, a "Design Decisions & Trade-offs" section (explaining why you chose MinIO/PostgreSQL/dbt/Dagster and how you handle ClinVar schema changes), and a single `docker compose up` quickstart command.

**Exit Criteria:** A stranger can read your `README.md` in two minutes, understand the system architecture, and reproduce the entire pipeline locally with one command.