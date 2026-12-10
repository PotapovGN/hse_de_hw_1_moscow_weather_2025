"""Загрузка суточной погоды Москвы в PostgreSQL."""

import json
import os
import subprocess
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pendulum
import psycopg2
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from weather_ingest import extract_weather, validate_weather_batch


def build_weather_ods(batch_id: str) -> None:
    project_dir = os.environ.get("WEATHER_DBT_DIR", "/opt/airflow/dbt")
    dbt_executable = os.environ.get("WEATHER_DBT_EXECUTABLE", "dbt")
    commands = [
        dbt_executable,
        "build",
        "--project-dir",
        project_dir,
        "--profiles-dir",
        project_dir,
        "--select",
        "+daily_weather_history",
        "--vars",
        json.dumps({"batch_id": batch_id}),
    ]
    with TemporaryDirectory(prefix="weather-dbt-") as directory:
        environment = {
            **os.environ,
            "DBT_LOG_PATH": str(Path(directory) / "logs"),
            "DBT_TARGET_PATH": str(Path(directory) / "target"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_USE_COLORS": "false",
        }
        result = subprocess.run(
            commands,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        print(result.stdout, end="")
        result.check_returncode()


def mark_weather_applied(batch_id: str) -> None:
    with closing(psycopg2.connect(os.environ["WEATHER_DATABASE_URL"])) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE raw.weather_batches
                SET applied_at = COALESCE(applied_at, CURRENT_TIMESTAMP)
                WHERE batch_id = %s
                """,
                (batch_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError(f"Пакет {batch_id} отсутствует в raw.weather_batches")
    print(f"Пакет {batch_id} применён, время первой успешной обработки сохранено")


with DAG(
    dag_id="moscow_weather",
    description="Open-Meteo → исходные пакеты PostgreSQL → типизированная суточная погода",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_id": Param("moscow_2025_01_01", type="string", pattern=r"^[a-z0-9][a-z0-9_-]{0,63}$"),
        "source": Param("fixture", type="string", enum=["fixture", "api"]),
        "start_date": Param("2025-01-01", type="string", format="date"),
        "end_date": Param("2025-01-03", type="string", format="date"),
    },
    tags=["weather", "hw2"],
) as dag:
    load_raw = PythonOperator(
        task_id="load_raw",
        python_callable=extract_weather,
        op_kwargs={
            "batch_id": "{{ params.batch_id }}",
            "source": "{{ params.source }}",
            "start_date": "{{ params.start_date }}",
            "end_date": "{{ params.end_date }}",
        },
        retries=2,
        retry_delay=timedelta(seconds=15),
        do_xcom_push=False,
    )
    validate_raw = PythonOperator(
        task_id="validate_raw",
        python_callable=validate_weather_batch,
        op_kwargs={"batch_id": "{{ params.batch_id }}"},
        do_xcom_push=False,
    )
    build_ods = PythonOperator(
        task_id="build_ods",
        python_callable=build_weather_ods,
        op_kwargs={"batch_id": "{{ params.batch_id }}"},
        do_xcom_push=False,
    )
    mark_applied = PythonOperator(
        task_id="mark_applied",
        python_callable=mark_weather_applied,
        op_kwargs={"batch_id": "{{ params.batch_id }}"},
        do_xcom_push=False,
    )

    load_raw >> validate_raw >> build_ods >> mark_applied
