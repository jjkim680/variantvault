WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY uid
            ORDER BY partition_date DESC, loaded_at DESC
        ) AS rn
    FROM {{ source('raw', 'pubmed_articles') }}
)
SELECT 
    uid, 
    partition_date, 
    object_key, 
    loaded_at,
    payload ->> 'title' AS title,
    payload ->> 'source' AS journal,
    payload ->> 'pubdate' AS pubdate, --.e.g. 2027 Mar 1
    payload ->> 'lastauthor' AS last_author
FROM ranked
WHERE rn = 1