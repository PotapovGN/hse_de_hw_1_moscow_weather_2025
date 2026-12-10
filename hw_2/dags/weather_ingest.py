import json
import logging
import os
import re
from contextlib import closing
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg2


LOGGER = logging.getLogger(__name__)
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
CITY = "Москва"
TIMEZONE = "Europe/Moscow"
BATCH_ID_PATTERN = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
DAILY_UNITS = {"time": "iso8601", "temperature_2m_mean": "°C", "precipitation_sum": "mm"}
MAX_PERIOD_DAYS = 366


def _parse_date(value):
    try:
        result = date.fromisoformat(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Ожидалась дата в формате YYYY-MM-DD, получено {value!r}.") from error
    if value != result.isoformat():
        raise ValueError(f"Ожидалась дата в формате YYYY-MM-DD, получено {value!r}.")
    return result


def _read_payload(batch_id, source, start_date, end_date):
    if source == "fixture":
        directory = Path(os.getenv("WEATHER_FIXTURE_DIR", "/opt/airflow/sample_data"))
        return (directory / f"{batch_id}.json").read_text(encoding="utf-8")

    params = {
        "latitude": 55.75,
        "longitude": 37.62,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "daily": "temperature_2m_mean,precipitation_sum",
        "timezone": TIMEZONE,
    }
    with urlopen(f"{ARCHIVE_URL}?{urlencode(params)}", timeout=45) as response:
        return response.read().decode("utf-8")


def _batch_metadata(cursor, batch_id):
    cursor.execute(
        """
        SELECT source, city, start_date, end_date
        FROM raw.weather_batches
        WHERE batch_id = %s
        """,
        (batch_id,),
    )
    return cursor.fetchone()


def extract_weather(batch_id: str, source: str, start_date: str, end_date: str) -> None:
    if not isinstance(batch_id, str) or not BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError("batch_id должен начинаться с a-z или 0-9 и содержать до 64 символов: a-z, 0-9, _ или -.")
    if source not in ("api", "fixture"):
        raise ValueError("source должен быть api или fixture.")
    start = _parse_date(start_date)
    end = _parse_date(end_date)
    if not 1 <= (end - start).days + 1 <= MAX_PERIOD_DAYS:
        raise ValueError(f"Длина периода должна быть от 1 до {MAX_PERIOD_DAYS} дней включительно.")

    expected_metadata = (source, CITY, start, end)
    with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
        with connection, connection.cursor() as cursor:
            metadata = _batch_metadata(cursor, batch_id)
    inserted = False
    if metadata is None:
        payload = _read_payload(batch_id, source, start, end)
        with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
            with connection, connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO raw.weather_batches (batch_id, source, city, start_date, end_date, payload)
                    VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                    ON CONFLICT (batch_id) DO NOTHING
                    """,
                    (batch_id, *expected_metadata, payload),
                )
                inserted = cursor.rowcount == 1
                metadata = _batch_metadata(cursor, batch_id)

    if metadata != expected_metadata:
        raise ValueError(
            f"Пакет {batch_id} уже зарегистрирован с другим источником или периодом. Укажите новый batch_id."
        )

    action = "сохранён" if inserted else "прочитан из raw (повтор)"
    LOGGER.info("Пакет %s %s: источник %s, период %s–%s.", batch_id, action, source, start, end)


def _check_number(value, name, day, minimum, maximum):
    if type(value) not in (int, Decimal):
        raise ValueError(f"{day}: {name} должно быть числом, получено {value!r}.")
    if not Decimal(value).is_finite() or not minimum <= value <= maximum:
        raise ValueError(f"{day}: {name}={value} вне допустимого диапазона [{minimum}, {maximum}].")


def validate_weather_batch(batch_id: str) -> int:
    with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT start_date, end_date, payload::text
                FROM raw.weather_batches
                WHERE batch_id = %s
                """,
                (batch_id,),
            )
            batch = cursor.fetchone()

    if batch is None:
        raise ValueError(f"Пакет {batch_id} отсутствует в raw.weather_batches.")
    start, end, raw_payload = batch
    payload = json.loads(raw_payload, parse_float=Decimal)
    if not isinstance(payload, dict) or payload.get("timezone") != TIMEZONE:
        raise ValueError(f"Пакет {batch_id}: ожидается объект Open-Meteo с часовым поясом {TIMEZONE}.")

    units = payload.get("daily_units")
    if not isinstance(units, dict) or any(units.get(key) != unit for key, unit in DAILY_UNITS.items()):
        raise ValueError(f"Пакет {batch_id}: неожиданное значение daily_units.")
    daily = payload.get("daily")
    if not isinstance(daily, dict) or any(not isinstance(daily.get(key), list) for key in DAILY_UNITS):
        raise ValueError(f"Пакет {batch_id}: в daily нужны массивы time, temperature_2m_mean и precipitation_sum.")

    days = [_parse_date(value) for value in daily["time"]]
    temperatures = daily["temperature_2m_mean"]
    precipitation = daily["precipitation_sum"]
    if len(days) != len(temperatures) or len(days) != len(precipitation):
        raise ValueError(f"Пакет {batch_id}: массивы daily имеют разную длину.")
    seen_days = set(days)
    if len(days) != len(seen_days):
        raise ValueError(f"Пакет {batch_id}: найдены дубли даты.")
    expected_days = {start + timedelta(days=offset) for offset in range((end - start).days + 1)}
    if seen_days != expected_days:
        missing = [day.isoformat() for day in sorted(expected_days - seen_days)[:5]]
        extra = [day.isoformat() for day in sorted(seen_days - expected_days)[:5]]
        raise ValueError(
            f"Пакет {batch_id}: период покрыт неверно. Пропуски {missing}, лишние даты {extra}."
        )

    for day, temperature, rain in zip(days, temperatures, precipitation):
        _check_number(temperature, "temperature_2m_mean", day, Decimal("-273.15"), Decimal("9999.99"))
        _check_number(rain, "precipitation_sum", day, 0, Decimal("999999.99"))

    LOGGER.info(
        "Пакет %s: %d уникальных дат, покрытие периода и диапазоны показателей проверены.",
        batch_id,
        len(days),
    )
    return len(days)
