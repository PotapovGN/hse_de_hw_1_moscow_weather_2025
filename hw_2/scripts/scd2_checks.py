"""Проверки результата SCD2 для демонстрационных прогонов Airflow."""

import os
from contextlib import closing
from datetime import date, datetime, timezone
from decimal import Decimal
from itertools import groupby
from typing import NamedTuple

import psycopg2


class WeatherVersion(NamedTuple):
    city: str
    weather_date: date
    mean_temperature_c: Decimal
    precipitation_mm: Decimal
    batch_id: str
    batch_seq: int
    version_id: str
    valid_from: datetime
    valid_to: datetime | None
    is_current: bool


def read_history(expected_versions: int, expected_current: int) -> tuple[WeatherVersion, ...]:
    with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT city, weather_date, mean_temperature_c, precipitation_mm,
                       batch_id, batch_seq, version_id::text, valid_from, valid_to, is_current
                FROM ods.daily_weather_history
                ORDER BY city, weather_date, valid_from, version_id
                """
            )
            rows = tuple(WeatherVersion(*row) for row in cursor.fetchall())

    current_count = sum(row.is_current for row in rows)
    if (len(rows), current_count) != (expected_versions, expected_current):
        raise RuntimeError(
            f"SCD2 содержит {len(rows)} версий и {current_count} актуальных "
            f"при ожидании {expected_versions} и {expected_current}"
        )

    identifiers = {row.version_id for row in rows}
    if any(not identifier or not identifier.strip() for identifier in identifiers):
        raise RuntimeError("У версии SCD2 отсутствует идентификатор")
    if len(identifiers) != len(rows):
        raise RuntimeError("Идентификаторы версий SCD2 повторяются")
    if any(row.weather_date is None for row in rows):
        raise RuntimeError("У версии SCD2 отсутствует дата наблюдения")

    for key, group in groupby(rows, key=lambda row: (row.city, row.weather_date)):
        versions = tuple(group)
        if sum(row.is_current for row in versions) != 1:
            raise RuntimeError(f"Для {key} должна быть ровно одна актуальная версия")
        for version in versions:
            if version.is_current != (version.valid_to is None):
                raise RuntimeError(f"Флаг актуальности расходится с интервалом версии {version.version_id}")
            if version.valid_from is None:
                raise RuntimeError(f"У версии {version.version_id} отсутствует начало интервала")
            if version.valid_to is not None and version.valid_from >= version.valid_to:
                raise RuntimeError(f"Версия {version.version_id} имеет неположительный интервал")
        for previous, following in zip(versions, versions[1:]):
            if previous.valid_to != following.valid_from:
                raise RuntimeError(f"Исторические интервалы для {key} должны быть смежными")

    print(f"Число версий SCD2 — {len(rows)}, число актуальных — {current_count}")
    return rows


def _utc(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        # Для меток без зоны dbt и PostgreSQL используют UTC.
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def verify_revision(rows: tuple[WeatherVersion, ...]) -> None:
    revised_day = date(2025, 1, 2)
    versions = tuple(row for row in rows if row.city == "Москва" and row.weather_date == revised_day)
    if len(versions) != 2:
        raise RuntimeError(f"Для Москвы на {revised_day} ожидались две исторические версии")

    original, corrected = versions
    if (original.mean_temperature_c, corrected.mean_temperature_c) != (Decimal("2.10"), Decimal("2.40")):
        raise RuntimeError(f"Для {revised_day} ожидалось исправление температуры с 2.10 до 2.40 °C")
    if original.is_current or not corrected.is_current or original.valid_to != corrected.valid_from:
        raise RuntimeError(f"На {revised_day} исходная версия должна закрыться в момент открытия исправленной")

    print(f"Москва, {revised_day}. Температура исправлена с 2.10 до 2.40 °C")
    for version in versions:
        end = _utc(version.valid_to) if version.valid_to is not None else "∞"
        print(
            f"Версия {version.version_id}, пакет {version.batch_id}, "
            f"{version.mean_temperature_c} °C, {version.precipitation_mm} мм, "
            f"интервал UTC [{_utc(version.valid_from)}, {end}), актуальна={version.is_current}"
        )


def verify_repeat(before: tuple[WeatherVersion, ...], after: tuple[WeatherVersion, ...]) -> None:
    if before != after:
        raise RuntimeError("Повтор пакета изменил историю SCD2")
    print(f"Повтор пакета воспроизвёл историю SCD2. Число совпавших версий — {len(after)}")
