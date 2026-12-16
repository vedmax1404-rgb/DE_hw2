CREATE TEMP TABLE incoming_rates ON COMMIT DROP AS
SELECT
    entry.record_date::date AS record_date,
    entry.effective_date::date AS effective_date,
    btrim(entry.country) AS country,
    btrim(entry.currency) AS currency,
    entry.exchange_rate::numeric AS exchange_rate,
    entry.src_line_nbr::integer AS src_line_nbr
FROM raw.exchange_rate_batches AS batch
CROSS JOIN LATERAL jsonb_to_recordset(batch.payload) AS entry (
    record_date text, effective_date text, country text, currency text,
    exchange_rate text, src_line_nbr text
)
WHERE batch.batch_id = %(batch_id)s;

WITH changed AS (
    INSERT INTO ods.exchange_rates AS target (
        record_date, effective_date, country, currency, exchange_rate, src_line_nbr
    )
    SELECT record_date, effective_date, country, currency, exchange_rate, src_line_nbr
    FROM incoming_rates
    ON CONFLICT (record_date, src_line_nbr) DO UPDATE SET
        effective_date = EXCLUDED.effective_date,
        country = EXCLUDED.country,
        currency = EXCLUDED.currency,
        exchange_rate = EXCLUDED.exchange_rate
    WHERE (target.effective_date, target.country, target.currency, target.exchange_rate)
        IS DISTINCT FROM
        (EXCLUDED.effective_date, EXCLUDED.country, EXCLUDED.currency, EXCLUDED.exchange_rate)
    RETURNING 1
), removed AS (
    DELETE FROM ods.exchange_rates AS target
    WHERE target.record_date = %(report_date)s
      AND NOT EXISTS (
          SELECT 1
          FROM incoming_rates AS incoming
          WHERE (incoming.record_date, incoming.src_line_nbr)
              = (target.record_date, target.src_line_nbr)
      )
    RETURNING 1
)
SELECT (SELECT count(*) FROM changed) AS upserted, (SELECT count(*) FROM removed) AS deleted;
