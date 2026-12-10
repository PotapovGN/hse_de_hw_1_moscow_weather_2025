{{ config(materialized='view') }}

SELECT
    city,
    weather_date,
    mean_temperature_c,
    precipitation_mm,
    batch_id,
    batch_seq,
    dbt_scd_id AS version_id,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    (dbt_valid_to IS NULL) AS is_current
FROM {{ ref('daily_weather_versions') }}
