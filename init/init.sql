CREATE SCHEMA IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.daily_weather (
    city TEXT NOT NULL CHECK (btrim(city) <> ''),
    weather_date DATE NOT NULL,
    mean_temperature_c NUMERIC(6, 2) NOT NULL
        CHECK (mean_temperature_c >= -273.15 AND mean_temperature_c <> 'NaN'::NUMERIC),
    precipitation_mm NUMERIC(8, 2) NOT NULL
        CHECK (precipitation_mm >= 0 AND precipitation_mm <> 'NaN'::NUMERIC),
    PRIMARY KEY (city, weather_date)
);
