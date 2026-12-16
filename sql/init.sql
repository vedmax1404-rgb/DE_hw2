CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS raw.exchange_rate_batches (
    batch_id TEXT PRIMARY KEY,
    report_date DATE NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('file', 'api')),
    expected_count INTEGER NOT NULL CHECK (expected_count >= 0),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'array')
);

CREATE TABLE IF NOT EXISTS ods.exchange_rates (
    record_date DATE NOT NULL,
    effective_date DATE NOT NULL,
    country TEXT NOT NULL CHECK (btrim(country) <> ''),
    currency TEXT NOT NULL CHECK (btrim(currency) <> ''),
    exchange_rate NUMERIC NOT NULL CHECK (
        exchange_rate > 0 AND exchange_rate NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    src_line_nbr INTEGER NOT NULL CHECK (src_line_nbr > 0),
    PRIMARY KEY (record_date, src_line_nbr)
);

CREATE TABLE IF NOT EXISTS ods.report_progress (
    report_date DATE PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES raw.exchange_rate_batches (batch_id)
);
