"""Собирает результаты реальных запусков Airflow на чистом стенде."""

import os
import time
from contextlib import closing
from decimal import Decimal

import psycopg2
import requests
from scd2_checks import read_history, verify_revision, verify_repeat


API = "http://airflow-webserver:8080/api/v1/dags/moscow_weather"
TASKS = ("load_raw", "validate_raw", "build_ods", "mark_applied")
SUCCESS = dict.fromkeys(TASKS, "success")
REJECTED = dict(zip(TASKS, ("success", "failed", "upstream_failed", "upstream_failed")))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def api_call(session, path="", method="GET", **kwargs):
    response = session.request(method, API + path, timeout=15, **kwargs)
    if not response.ok:
        raise RuntimeError(f"{method} {path}: {response.status_code} {response.text}")
    return response


def wait_for_dag(session):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            response = session.get(API, timeout=15)
        except requests.ConnectionError:
            time.sleep(2)
            continue
        if response.status_code not in (404, 502, 503):
            response.raise_for_status()
            return
        time.sleep(2)
    raise TimeoutError("DAG moscow_weather не появился. Проверьте ошибки импорта DAG.")


def run_batch(session, label, batch_id, start_date, end_date, expected_tasks=SUCCESS):
    run_id = f"manual__weather_{label}"
    prefix = f"/dagRuns/{run_id}"
    conf = {"batch_id": batch_id, "source": "fixture", "start_date": start_date, "end_date": end_date}
    api_call(session, "/dagRuns", "POST", json={"dag_run_id": run_id, "conf": conf})
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        run = api_call(session, prefix).json()
        if run["state"] in ("success", "failed"):
            break
        time.sleep(2)
    else:
        raise TimeoutError(f"DAG Run {run_id} не завершился за 300 секунд.")

    instances = api_call(session, f"{prefix}/taskInstances").json()["task_instances"]
    states = {instance["task_id"]: instance["state"] for instance in instances}
    print(f"\n{run_id} | {batch_id} | {start_date}–{end_date} | DAG: {run['state']}")
    print("Задачи: " + ", ".join(f"{task}: {states.get(task)}" for task in TASKS))
    for task in TASKS:
        if states.get(task) in ("success", "failed"):
            log = api_call(
                session, f"{prefix}/taskInstances/{task}/logs/1",
                params={"full_content": "true"}, headers={"Accept": "text/plain"},
            ).text
            markers = ("Пакет ", "вне допустимого диапазона", "PASS=", "ERROR=", "DELETE", "INSERT")
            for line in log.splitlines():
                if any(marker in line for marker in markers):
                    print(f"  {task} | {line.strip()}")

    expected_state = "failed" if "failed" in expected_tasks.values() else "success"
    require(run["state"] == expected_state and states == expected_tasks, f"Неожиданный результат {run_id}")


def read_layers(expected_rows, expected_raw, expected_applied):
    with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute("SELECT count(*), count(applied_at) FROM raw.weather_batches")
            raw = cursor.fetchone()
            cursor.execute(
                """
                SELECT city, weather_date, mean_temperature_c, precipitation_mm, batch_id
                FROM ods.daily_weather
                ORDER BY city, weather_date
                """
            )
            rows = cursor.fetchall()
    key_count = len({row[:2] for row in rows})
    print(f"RAW: пакетов {raw[0]}, применено {raw[1]} | ODS: строк {len(rows)}, уникальных ключей {key_count}")
    require(raw == (expected_raw, expected_applied), f"Неожиданное состояние RAW: {raw}")
    require(len(rows) == key_count == expected_rows, "Число строк или уникальных ключей отличается от ожидаемого.")
    return rows


def main():
    with requests.Session() as session:
        session.auth = (os.environ["AIRFLOW_ADMIN_USERNAME"], os.environ["AIRFLOW_ADMIN_PASSWORD"])
        wait_for_dag(session)
        tasks = api_call(session, "/tasks").json()["tasks"]
        edges = {(task["task_id"], successor) for task in tasks for successor in task["downstream_task_ids"]}
        require(edges == set(zip(TASKS[:-1], TASKS[1:])), f"Неожиданная топология DAG: {edges}")
        print("Граф из API Airflow: " + " → ".join(TASKS))

        first = ("moscow_2025_01_01", "2025-01-01", "2025-01-03")
        second = ("moscow_2025_01_04", "2025-01-04", "2025-01-05")
        run_batch(session, "first", *first)
        read_history(3, 3)
        read_layers(3, 1, 1)
        run_batch(session, "second", *second)
        second_history = read_history(5, 5)
        after_second = read_layers(5, 2, 2)
        run_batch(session, "repeat_second", *second)
        verify_repeat(second_history, read_history(5, 5))
        require(read_layers(5, 2, 2) == after_second, "Повтор второго пакета изменил ODS.")

        run_batch(session, "revision", "moscow_2025_01_02_revision", "2025-01-02", "2025-01-02")
        revised_history = read_history(6, 5)
        verify_revision(revised_history)
        after_revision = read_layers(5, 3, 3)
        before, after = after_second[1], after_revision[1]
        require(after[2] == Decimal("2.40") and before[2] == Decimal("2.10"), "Исправление не применилось.")
        print(f"Исправление {after[1]}: температура {before[2]} → {after[2]} °C, пакет {after[4]}.")
        run_batch(session, "repeat_revision", "moscow_2025_01_02_revision", "2025-01-02", "2025-01-02")
        verify_repeat(revised_history, read_history(6, 5))

        run_batch(session, "repeat_first", *first)
        verify_repeat(revised_history, read_history(6, 5))
        require(read_layers(5, 3, 3) == after_revision, "Старый пакет перезаписал более свежие данные.")

        run_batch(session, "bad", "moscow_2025_01_06_bad", "2025-01-06", "2025-01-06", REJECTED)
        require(revised_history == read_history(6, 5), "Отклонённый пакет изменил историю.")
        require(read_layers(5, 4, 3) == after_revision, "Отклонённый пакет изменил ODS.")
        print("\nВсе сценарии подтверждены.")


if __name__ == "__main__":
    main()
