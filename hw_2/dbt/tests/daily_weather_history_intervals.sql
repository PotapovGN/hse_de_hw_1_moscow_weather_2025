WITH ordered_versions AS (
    SELECT
        city,
        weather_date,
        version_id,
        valid_from,
        valid_to,
        lead(valid_from) OVER (
            PARTITION BY city, weather_date ORDER BY valid_from, version_id
        ) AS next_valid_from,
        count(*) FILTER (WHERE is_current) OVER (
            PARTITION BY city, weather_date
        ) AS current_versions
    FROM {{ ref('daily_weather_history') }}
)

SELECT *
FROM ordered_versions
WHERE current_versions <> 1
   OR valid_from IS NULL
   OR valid_to IS DISTINCT FROM next_valid_from
   OR valid_to <= valid_from
