SELECT city, weather_date
FROM {{ ref('daily_weather') }}
GROUP BY city, weather_date
HAVING count(*) > 1
