SELECT city, weather_date, mean_temperature_c, precipitation_mm
FROM {{ ref('daily_weather') }}
WHERE mean_temperature_c < -273.15
   OR mean_temperature_c = 'NaN'::numeric
   OR precipitation_mm < 0
   OR precipitation_mm = 'NaN'::numeric
