WITH positions AS (
    SELECT
        uid,
        partition_date,
        NULLIF(
            payload -> 'variation_set' -> 0 -> 'variation_loc' -> 0 ->> 'start', ''
        )::BIGINT AS start_pos,
        NULLIF(
            payload -> 'variation_set' -> 0 -> 'variation_loc' -> 0 ->> 'stop', ''
        )::BIGINT AS stop_pos
    FROM {{ source('raw', 'clinvar_variants') }}
)
SELECT
    uid,
    partition_date,
    start_pos,
    stop_pos
FROM positions
WHERE start_pos <= 0
   OR stop_pos <= 0
   OR start_pos > stop_pos