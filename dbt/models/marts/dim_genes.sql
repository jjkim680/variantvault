WITH genes AS (
    SELECT
        g.elem ->> 'geneid' AS gene_id,
        NULLIF(g.elem ->> 'symbol', '') AS gene_symbol,
        NULLIF(g.elem ->> 'strand', '') AS strand,
        NULLIF(s.chromosome, '') AS chromosome
    FROM {{ ref('stg_clinvar_variants') }} AS s
    CROSS JOIN LATERAL jsonb_array_elements(COALESCE(s.genes_json, '[]'::jsonb)) AS g(elem)
    WHERE NULLIF(g.elem ->> 'geneid', '') IS NOT NULL
),
ranked AS (
    SELECT
        gene_id,
        gene_symbol,
        strand,
        chromosome,
        ROW_NUMBER() OVER (
            PARTITION BY gene_id
            ORDER BY
                (strand IS NOT NULL) DESC,
                (chromosome IS NOT NULL) DESC,
                gene_symbol
        ) AS rn
    FROM genes
)
SELECT
    gene_id,
    gene_symbol,
    strand,
    chromosome
FROM ranked
WHERE rn = 1