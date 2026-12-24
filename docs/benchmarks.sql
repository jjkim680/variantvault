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
SELECT
    g.gene_symbol,
    COUNT(DISTINCT f.uid) FILTER (
        WHERE f.clinical_significance ILIKE '%uncertain%'
    ) AS uncertain_variant_count,
    COUNT(DISTINCT p.uid) AS pubmed_article_mentions
FROM gold.dim_genes AS g
LEFT JOIN gold.fact_variant_annotations AS f 
ON f.gene_id = g.gene_id
LEFT JOIN silver.stg_pubmed_articles AS p 
ON p.title ILIKE '%' || g.gene_symbol || '%'
GROUP BY g.gene_id, g.gene_symbol
ORDER BY uncertain_variant_count DESC, pubmed_article_mentions DESC;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    COALESCE(d.disease_name, 'Unclassified') AS disease_name, 
    f.review_status,
    COUNT(*) AS variant_counts
FROM gold.fact_variant_annotations AS f
LEFT JOIN gold.dim_diseases d ON f.disease_id = d.disease_id
GROUP BY 1, 2
ORDER BY variant_counts DESC;