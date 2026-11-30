# ДЗ-1 · Погода в Москве за 2025 год

[Ноутбук](notebooks/etl.ipynb) загружает в PostgreSQL среднюю суточную температуру и сумму осадков. REST API Open-Meteo подходит для задачи, поскольку отдаёт все 365 дней одним запросом без ключа.

## Источник

`GET https://archive-api.open-meteo.com/v1/archive` · координаты `55.75, 37.62` · часовой пояс `Europe/Moscow`. [Запрос со всеми параметрами](https://archive-api.open-meteo.com/v1/archive?latitude=55.75&longitude=37.62&start_date=2025-01-01&end_date=2025-12-31&daily=temperature_2m_mean%2Cprecipitation_sum&timezone=Europe%2FMoscow) · [Документация Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)

Фрагмент ответа за 1 января. Дата, температура и осадки одного дня занимают одинаковую позицию в трёх массивах.

```json
{
  "daily": {
    "time": ["2025-01-01"],
    "temperature_2m_mean": [-2.6],
    "precipitation_sum": [3.9]
  }
}
```

## Загрузка и схема данных

Open-Meteo (JSON за год) → Jupyter (проверка и сборка строк по датам) → PostgreSQL (`weather.daily_weather`).

| Источник | Тип в JSON | Поле в PostgreSQL | Значение |
|---|---|---|---|
| Город из конфигурации | — | `city TEXT` | Москва |
| `daily.time[]` | Строка ISO 8601 | `weather_date DATE` | Местная дата |
| `daily.temperature_2m_mean[]` | Число | `mean_temperature_c NUMERIC(6,2)` | Средняя температура на высоте 2 м, °C |
| `daily.precipitation_sum[]` | Число | `precipitation_mm NUMERIC(8,2)` | Осадки за сутки, мм |

Первичный ключ — `(city, weather_date)`. При повторной загрузке ноутбук обновляет только изменившиеся значения. Перед фиксацией транзакции он сверяет все строки с ответом API.

## Запуск

Для macOS и Linux нужны Git, Python 3.12 и Docker с Compose.

```bash
git clone https://github.com/PotapovGN/hse_de_hw_1_moscow_weather_2025.git
cd hse_de_hw_1_moscow_weather_2025
cp -n .env.example .env
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
docker compose up -d --wait
jupyter nbconvert --to notebook --execute --inplace notebooks/etl.ipynb
```

Пароль и порт задаются в `.env` до первого запуска. Для проверки на дубли повторите последнюю команду и посчитайте строки в базе.

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) FROM weather.daily_weather;"'
```

## Результат

| Запуск | Вставлено или обновлено | Строк в таблице |
|---|---:|---:|
| Первый | 365 | 365 |
| Повторный | 0 | 365 |

![Вывод последней ячейки: число строк и первые пять дней января](docs/notebook-result.png)

## Что можно улучшить

Вынести координаты и часовые пояса в справочник, чтобы загружать погоду для нескольких городов.
