{{ config(materialized='table') }}

WITH events AS (
    SELECT *,
           lag(exchange_rate) OVER (
               PARTITION BY country, currency ORDER BY effective_date
           ) AS previous_rate
    FROM {{ ref('rate_events') }}
), changes AS (
    SELECT
        country,
        currency,
        exchange_rate,
        effective_date AS valid_from,
        lead(effective_date) OVER (
            PARTITION BY country, currency ORDER BY effective_date
        ) AS valid_to
    FROM events
    WHERE exchange_rate IS DISTINCT FROM previous_rate
)
SELECT country, currency, exchange_rate, valid_from, valid_to, valid_to IS NULL AS is_current
FROM changes
