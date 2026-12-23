WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY uid
            ORDER BY partition_date DESC, loaded_at DESC
        ) AS rn
    FROM {{ source('raw', 'clinvar_variants') }}
)
SELECT 
    uid, 
    partition_date, 
    object_key, 
    loaded_at,
    payload ->> 'accession' AS accession,
    payload ->> 'accession_version' AS accession_version,
    payload -> 'germline_classification' ->> 'description' AS clinical_significance,
    payload -> 'germline_classification' ->> 'review_status' AS review_status,
    NULLIF(payload -> 'germline_classification' ->> 'last_evaluated', '')::TIMESTAMP::DATE AS last_evaluated_date,
    payload ->> 'obj_type' AS obj_type,
    payload ->> 'title' AS title,
    payload -> 'variation_set' -> 0 ->> 'variant_type' AS variant_type,
    payload -> 'variation_set' -> 0 ->> 'cdna_change' AS cdna_change,
    payload -> 'variation_set' -> 0 ->> 'canonical_spdi' AS canonical_spdi,
    payload ->> 'chr_sort' AS chromosome,
    payload -> 'genes' AS genes_json,
    payload -> 'germline_classification' -> 'trait_set' AS trait_set_json
FROM ranked
WHERE rn = 1