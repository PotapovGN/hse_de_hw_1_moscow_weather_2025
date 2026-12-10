{% snapshot daily_weather_versions %}

{{ config(
    target_schema='history',
    unique_key='weather_key',
    strategy='check',
    check_cols=['mean_temperature_c', 'precipitation_mm'],
    hard_deletes='ignore'
) }}

SELECT
    jsonb_build_array(city, weather_date)::text AS weather_key,
    city,
    weather_date,
    mean_temperature_c,
    precipitation_mm,
    batch_id,
    batch_seq
FROM {{ ref('daily_weather') }}

{% endsnapshot %}
