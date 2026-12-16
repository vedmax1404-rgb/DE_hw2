\pset pager off
\echo RAW
SELECT batch_id, report_date, expected_count, jsonb_array_length(payload) AS rows
FROM raw.exchange_rate_batches
ORDER BY report_date, captured_at, batch_id;

\echo ODS
SELECT record_date, count(*) AS rows,
       count(*) - count(DISTINCT src_line_nbr) AS duplicate_keys
FROM ods.exchange_rates
GROUP BY record_date
ORDER BY record_date;

\echo Progress
SELECT progress.report_date, progress.batch_id, batch.captured_at
FROM ods.report_progress AS progress
JOIN raw.exchange_rate_batches AS batch USING (batch_id)
ORDER BY progress.report_date;

\echo SCD2
SELECT count(*) AS versions, count(*) FILTER (WHERE is_current) AS current_versions
FROM ods.exchange_rate_history;

SELECT country, currency, exchange_rate, valid_from, valid_to, is_current
FROM ods.exchange_rate_history
WHERE country = 'Albania' AND currency = 'Lek'
ORDER BY valid_from;
