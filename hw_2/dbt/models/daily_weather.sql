{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['city', 'weather_date'],
    full_refresh=false,
    indexes=[{'columns': ['city', 'weather_date'], 'unique': true}]
) }}

SELECT
    incoming.city,
    incoming.weather_date,
    incoming.mean_temperature_c,
    incoming.precipitation_mm,
    incoming.batch_seq,
    incoming.batch_id
FROM {{ ref('weather_batch_rows') }} AS incoming
{% if is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS loaded
    WHERE loaded.city = incoming.city
      AND loaded.weather_date = incoming.weather_date
      AND loaded.batch_seq >= incoming.batch_seq
)
{% endif %}
