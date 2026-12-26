# VariantVault Query Benchmarks (`EXPLAIN (ANALYZE, BUFFERS)`)

All queries are defined in [docs/benchmarks.sql](benchmarks.sql) and benchmarked inside PostgreSQL 16 (`variantvault-postgres`).

## Phase 1: Small Scale (152 variants, 7 genes, 11 diseases, 149 PubMed articles)

### Foreign-Key Indexes (`dbt/dbt_project.yml` `post-hook`)
Added B-tree indexes on `gold.fact_variant_annotations` (`gene_id`, `disease_id`). At 152 rows (~4 cached 8 KB pages), PostgreSQL's planner rightly kept `Seq Scan` + `Hash Join` (`0.535 ms` → `0.683 ms` on Query 1, `0.396 ms` → `0.371 ms` on Query 3), since reading 4 pages sequentially is faster than traversing a B-tree index.

### Query 2 — Pre-aggregating CTEs Before `ILIKE` Join
The real bottleneck at small scale was Query 2 (`76.0 ms`): joining `dim_genes` to `fact_variant_annotations` *before* matching PubMed titles with `ILIKE` produced a `Nested Loop Left Join` that discarded `21,115` pairs. Pre-aggregating `variant_counts` and `pubmed_counts` in separate CTEs before joining cut runtime by **~11×**:

| Metric (Query 2 @ 152 variants) | Before (fan-out join) | After (pre-aggregated CTEs) | Improvement |
| --- | ---: | ---: | ---: |
| Total execution time | `76.0 ms` | `~7 ms` | **~11× faster** |
| Nested Loop Left Join | `68.6 ms` | `6.7 ms` | **~10× faster** |
| Rows removed by `ILIKE` filter | `21,115` | `1,006` | **~21× fewer checks** |
| Rows emitted by join | `1,836` | `41` | **~45× smaller** |

---

## Phase 2: Scaled Up — 12-Gene Oncology Panel (`NCBI_RETMAX=1000`)

| Table | Phase 1 | Phase 2 | Growth |
| --- | ---: | ---: | ---: |
| `gold.fact_variant_annotations` | `152` | **`12,000`** | **~79×** |
| `gold.dim_genes` | `7` | **`7,759`** | **~1,108×** |
| `gold.dim_diseases` | `11` | **`102`** | **~9×** |
| `silver.stg_pubmed_articles` | `149` | **`8,432`** | **~57×** |

### Real Scaling Bug Caught by dbt (`unique_dim_genes_gene_id`)
Scaling to 12,000 variants caused `unique_dim_genes_gene_id` to fail with **17 duplicate `gene_id`s**. Because `dim_genes.sql` previously used `SELECT DISTINCT` across all 4 columns (`gene_id, gene_symbol, strand, chromosome`), variants for the same gene with inconsistent `strand` or `chromosome` values emitted multiple rows per `gene_id`. Replaced `SELECT DISTINCT` with `ROW_NUMBER() OVER (PARTITION BY gene_id ORDER BY (strand IS NOT NULL) DESC, (chromosome IS NOT NULL) DESC, gene_symbol)` + `WHERE rn = 1` in [dim_genes.sql](../dbt/models/marts/dim_genes.sql).

### Query 2 — Eliminating the O(G × P) `ILIKE` Nested Loop (~212× Faster)
At 7,759 genes × 8,432 PubMed titles, the `ILIKE` `Nested Loop Left Join` exploded to **65.4 million** substring comparisons (`143,350.4 ms` / **2m 23s**), discarding `65,415,487` pairs. Replacing `ILIKE` with **tokenized exact-word matching** (`regexp_split_to_table(UPPER(p.title), '[^A-Z0-9]+')`) let PostgreSQL execute a **`Merge Left Join`** on exact equality:

| Metric (Query 2 @ 12K variants) | Before (`ILIKE` Nested Loop) | After (Tokenized `Merge Left Join`) | Improvement |
| --- | ---: | ---: | ---: |
| Total execution time | `143,350.4 ms` (2m 23s) | **`675.0 ms`** (0.67s) | **~212× faster** |
| Join algorithm | `Nested Loop Left Join` | `Merge Left Join` (`=`) | Eliminated O(G × P) join |
| Rows removed by join filter | `65,415,487` | **`0`** | **100% eliminated** |
| Rows emitted by join | `15,986` | `10,081` | **5,905 false positives removed** |
| Buffers | `shared hit=3859, temp r/w=999` | `shared hit=3859, temp r=2218 w=2383` | Token sort spilled to temp disk |

Exact word-token matching also eliminated false-positive substring matches (such as `"ATM"` matching `"treatment"` or `"APC"` matching `"capacity"`).

### Queries 1 & 3 at 12K Variants
- **Query 1** (pathogenic rank): `13.537 ms` (`Seq Scan` on `fact_variant_annotations`, `shared hit=256`; `dim_genes`, `shared hit=54`).
- **Query 3** (disease × review status): `8.387 ms` (`Seq Scan` + `Hash Left Join`, `shared hit=258`).
- **Why `clinical_significance` is not indexed:** Leading-wildcard `ILIKE '%...%'` queries cannot use standard B-tree or Hash indexes, and the column has low cardinality (5 distinct values).

### Remaining Optimization Opportunity
The `675 ms` Query 2 runtime is dominated by two `work_mem` spills: re-sorting wide raw `JSONB` rows in the `silver.stg_pubmed_articles` view (`external merge Disk: 4000kB`) and deduplicating/sorting `133,772` title tokens (`external sort Disk: 4000kB`). Materializing `stg_pubmed_articles` (or pre-tokenizing titles in dbt) would remove both spills.
