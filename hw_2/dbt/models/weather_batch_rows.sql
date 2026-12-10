{{ config(materialized='ephemeral') }}

{% set batch_id = var('batch_id') %}
{% if batch_id is not string or not modules.re.fullmatch('[A-Za-z0-9][A-Za-z0-9_-]{0,63}', batch_id) %}
    {{ exceptions.raise_compiler_error('batch_id must be 1-64 alphanumeric, underscore or hyphen characters and start with a letter or digit') }}
{% endif %}

SELECT
    batch.city,
    observation.weather_date_text::date AS weather_date,
    (
        batch.payload -> 'daily' -> 'temperature_2m_mean' ->> ((observation.day_position - 1)::integer)
    )::numeric(6, 2) AS mean_temperature_c,
    (
        batch.payload -> 'daily' -> 'precipitation_sum' ->> ((observation.day_position - 1)::integer)
    )::numeric(8, 2) AS precipitation_mm,
    batch.batch_seq,
    batch.batch_id
FROM (
    SELECT city, payload, batch_seq, batch_id
    FROM {{ source('weather_archive', 'weather_batches') }}
    WHERE batch_id = '{{ batch_id }}'
) AS batch
CROSS JOIN LATERAL jsonb_array_elements_text(batch.payload -> 'daily' -> 'time')
    WITH ORDINALITY AS observation(weather_date_text, day_position)
