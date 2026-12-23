SELECT
    uid,
    accession,
    genes_json -> 0 ->> 'geneid' AS gene_id,
    d.disease_id AS disease_id,
    clinical_significance,
    review_status,
    last_evaluated_date,
    variant_type,
    cdna_change
FROM {{ ref('stg_clinvar_variants') }} 
LEFT JOIN {{ ref('dim_diseases') }} AS d
ON trait_set_json -> 0 ->> 'trait_name' = d.disease_name