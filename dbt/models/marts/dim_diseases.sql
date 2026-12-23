WITH traits AS (
    SELECT
        t.elem ->> 'trait_name' AS disease_name,
        MAX(CASE WHEN x.xref ->> 'db_source' = 'MedGen' THEN x.xref ->> 'db_id' END) AS medgen_id,
        MAX(CASE WHEN x.xref ->> 'db_source' = 'OMIM'   THEN x.xref ->> 'db_id' END) AS omim_id
    FROM {{ ref('stg_clinvar_variants') }} AS s
    CROSS JOIN LATERAL jsonb_array_elements(COALESCE(s.trait_set_json, '[]'::jsonb)) AS t(elem)
    LEFT JOIN LATERAL jsonb_array_elements(COALESCE(t.elem -> 'trait_xrefs', '[]'::jsonb)) AS x(xref)
        ON TRUE
    WHERE NULLIF(t.elem ->> 'trait_name', '') IS NOT NULL
    GROUP BY t.elem ->> 'trait_name'
)
SELECT
    COALESCE(medgen_id, md5(disease_name)) AS disease_id,
    disease_name,
    medgen_id,
    omim_id
FROM traits