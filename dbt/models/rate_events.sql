{{ config(materialized='view') }}

WITH ranked AS (
    SELECT
        country,
        currency,
        effective_date,
        exchange_rate,
        row_number() OVER (
            PARTITION BY country, currency, effective_date
            ORDER BY record_date DESC, src_line_nbr DESC
        ) AS priority
    FROM {{ source('ods', 'exchange_rates') }}
)
SELECT country, currency, effective_date, exchange_rate
FROM ranked
WHERE priority = 1
