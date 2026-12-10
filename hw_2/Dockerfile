FROM apache/airflow:2.11.0-python3.11

COPY --chown=airflow:root requirements.txt /tmp/weather-requirements.txt

# dbt получает собственное окружение. Системный Python остаётся окружением Airflow.
RUN python -c "import psycopg2, requests" \
    && python -m venv /opt/airflow/dbt-venv \
    && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/weather-requirements.txt
