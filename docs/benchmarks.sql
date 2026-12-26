EXPLAIN (ANALYZE, BUFFERS)
WITH counted_variants AS (
    SELECT 
        gene_id, 
        COUNT(*) AS variant_count
    FROM gold.fact_variant_annotations AS v
    WHERE clinical_significance ILIKE '%pathogenic%'
    GROUP BY gene_id
)
SELECT 
    g.gene_id,
    g.gene_symbol,
    variant_count,
    RANK() OVER (
        ORDER BY variant_count DESC
    ) AS rn
FROM counted_variants 
JOIN gold.dim_genes AS g
    ON counted_variants.gene_id = g.gene_id
ORDER BY rn ASC;


EXPLAIN (ANALYZE, BUFFERS)
WITH variant_counts AS (
    SELECT 
        gene_id,
        COUNT(*) FILTER (
            WHERE clinical_significance ILIKE '%uncertain%'
        ) AS uncertain_variant_count
    FROM gold.fact_variant_annotations
    GROUP BY gene_id
), 

pubmed_tokens AS (
    SELECT DISTINCT
        p.uid,
        token
    FROM silver.stg_pubmed_articles AS p
    CROSS JOIN LATERAL regexp_split_to_table(UPPER(p.title), '[^A-Z0-9]+') AS token
    WHERE token <> ''
),
pubmed_counts AS (
    SELECT
        g.gene_id,
        COUNT(t.uid) AS pubmed_article_mentions
    FROM gold.dim_genes AS g
    LEFT JOIN pubmed_tokens AS t
        ON t.token = UPPER(g.gene_symbol)
    GROUP BY g.gene_id
)

SELECT
    g.gene_symbol,
    COALESCE(
        v.uncertain_variant_count, 0
    ) AS uncertain_variant_count,
    COALESCE(
        p.pubmed_article_mentions, 0
    ) AS pubmed_article_mentions
FROM gold.dim_genes AS g
LEFT JOIN variant_counts AS v 
    ON v.gene_id = g.gene_id
LEFT JOIN pubmed_counts AS p 
    ON p.gene_id = g.gene_id
ORDER BY uncertain_variant_count DESC, pubmed_article_mentions DESC;


EXPLAIN (ANALYZE, BUFFERS)
SELECT
    COALESCE(d.disease_name, 'Unclassified') AS disease_name, 
    f.review_status,
    COUNT(*) AS variant_counts
FROM gold.fact_variant_annotations AS f
LEFT JOIN gold.dim_diseases d 
    ON f.disease_id = d.disease_id
GROUP BY 1, 2
ORDER BY variant_counts DESC;