WITH current_history AS (
    SELECT city, weather_date, mean_temperature_c, precipitation_mm
    FROM {{ ref('daily_weather_history') }}
    WHERE is_current
)

SELECT
    coalesce(ods.city, history.city) AS city,
    coalesce(ods.weather_date, history.weather_date) AS weather_date,
    ods.mean_temperature_c AS ods_temperature_c,
    history.mean_temperature_c AS history_temperature_c,
    ods.precipitation_mm AS ods_precipitation_mm,
    history.precipitation_mm AS history_precipitation_mm
FROM {{ ref('daily_weather') }} AS ods
FULL JOIN current_history AS history
    ON ods.city = history.city
   AND ods.weather_date = history.weather_date
WHERE ods.city IS NULL
   OR history.city IS NULL
   OR ods.mean_temperature_c IS DISTINCT FROM history.mean_temperature_c
   OR ods.precipitation_mm IS DISTINCT FROM history.precipitation_mm
