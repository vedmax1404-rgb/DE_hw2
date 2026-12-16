WITH intervals AS (
    SELECT *,
           lead(valid_from) OVER (
               PARTITION BY country, currency ORDER BY valid_from
           ) AS next_start
    FROM {{ ref('exchange_rate_history') }}
)
SELECT *
FROM intervals
WHERE (valid_to IS NOT NULL AND valid_to <= valid_from)
   OR valid_to IS DISTINCT FROM next_start
   OR is_current IS DISTINCT FROM (next_start IS NULL)
