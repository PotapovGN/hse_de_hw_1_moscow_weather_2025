CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS raw.weather_batches (
    batch_seq BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    batch_id TEXT PRIMARY KEY CHECK (batch_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'),
    source TEXT NOT NULL CHECK (source IN ('api', 'fixture')),
    city TEXT NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    payload JSONB NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    applied_at TIMESTAMPTZ,
    CHECK (start_date <= end_date)
);
