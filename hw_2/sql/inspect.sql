SELECT
    batch_seq,
    batch_id,
    source,
    city,
    start_date,
    end_date,
    captured_at,
    applied_at,
    payload #>> '{daily,time,0}' AS first_date,
    payload #>> '{daily,temperature_2m_mean,0}' AS first_temperature_c,
    payload #>> '{daily,precipitation_sum,0}' AS first_precipitation_mm
FROM raw.weather_batches
ORDER BY batch_seq;

SELECT
    city,
    weather_date,
    mean_temperature_c,
    precipitation_mm,
    batch_seq,
    batch_id
FROM ods.daily_weather
ORDER BY city, weather_date
LIMIT 20;

SELECT count(*) AS raw_batches, count(applied_at) AS applied_batches
FROM raw.weather_batches;

SELECT
    count(*) AS ods_rows,
    count(DISTINCT (city, weather_date)) AS ods_unique_keys
FROM ods.daily_weather;

SELECT city, weather_date, mean_temperature_c, precipitation_mm, batch_id,
       version_id, valid_from, valid_to, is_current
FROM ods.daily_weather_history
WHERE city = 'Москва' AND weather_date = DATE '2025-01-02'
ORDER BY valid_from;
