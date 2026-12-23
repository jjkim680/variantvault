SELECT DISTINCT
    g.elem ->> 'geneid' AS gene_id,
    g.elem ->> 'symbol' AS gene_symbol,
    g.elem ->> 'strand' AS strand,
    s.chromosome
FROM {{ ref('stg_clinvar_variants') }} AS s
CROSS JOIN LATERAL jsonb_array_elements(COALESCE(s.genes_json, '[]'::jsonb)) AS g(elem)
WHERE g.elem ->> 'geneid' IS NOT NULL