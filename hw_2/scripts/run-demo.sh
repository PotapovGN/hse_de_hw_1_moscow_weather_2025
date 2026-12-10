#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
env_file=.env.example
if [[ -f .env ]]; then
    env_file=.env
fi

export AIRFLOW_UI_PORT=0
project="weather-demo-$(date -u +%Y%m%d%H%M%S)-$$"
compose=(docker compose --env-file "$env_file" --project-name "$project")

"${compose[@]}" build airflow-init
"${compose[@]}" up --detach --wait --wait-timeout 300 airflow-webserver airflow-scheduler
address=$("${compose[@]}" port airflow-webserver 8080)
printf 'Airflow: http://%s\n' "$address"
printf 'Остановить стенд: docker compose --env-file %s --project-name %s stop\n' "$env_file" "$project"

mkdir -p evidence
report=$(mktemp evidence/.airflow-demo.XXXXXX)
trap 'rm -f "$report"' EXIT
"${compose[@]}" exec -T airflow-scheduler python -u /opt/airflow/weather-scripts/demo.py | tee "$report"
mv "$report" evidence/airflow-scd2-demo.txt
printf 'Отчёт: evidence/airflow-scd2-demo.txt\n'
printf "Прочитать RAW, ODS и историю: %s exec -T postgres sh -c '%s' < sql/inspect.sql\n" \
    "${compose[*]}" 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
