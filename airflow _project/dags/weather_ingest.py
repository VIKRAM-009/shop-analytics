"""
### weather_ingest

Collects one UTC day of hourly weather for every city in
`include/config/cities.yaml` and loads it into `raw.weather_hourly`.

**Flow**

1. `create_tables`: idempotent DDL (`sql/schema.sql`)
2. `wait_for_api`: sensor that waits until Open-Meteo answers (reschedule mode, so it
   frees its worker slot between checks)
3. `get_cities` → `extract_city` (**dynamic task mapping**, one task per city, limited to
   3 at a time by the `open_meteo_api` pool, retried with exponential backoff).
   Each task lands the raw JSON in `data/raw/weather/date=YYYY-MM-DD/<city>.json`.
4. `load_to_postgres`: replaces that day's rows (idempotent), then updates the
   `weather_raw_hourly` **asset**, which triggers `weather_transform`.

**Which day?** A scheduled run processes the last complete UTC day (yesterday).
Trigger manually with the `day` param (YYYY-MM-DD) to reprocess any date, or backfill with
`airflow backfill create --dag-id weather_ingest --from-date 2026-11-01 --to-date 2026-11-30`.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, PokeReturnValue, Variable, dag, get_current_context, task

from include.weather.assets import RAW_WEATHER_HOURLY
from include.weather.client import api_is_up, fetch_hourly
from include.weather.config import API_POOL, RAW_DIR, WEATHER_DB_CONN_ID, load_cities, slugify
from include.weather.dates import target_day
from include.weather.notify import task_failure_callback
from include.weather.transform import COLUMNS, payload_to_rows

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": task_failure_callback,
}


def weather_source() -> str:
    return Variable.get("weather_source", default="api")


@dag(
    dag_id="weather_ingest",
    description="Ingest hourly weather for all cities into raw.weather_hourly",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=3,
    default_args=DEFAULT_ARGS,
    template_searchpath=["/opt/airflow/dags/sql"],
    params={
        "day": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Optional: process this UTC day (YYYY-MM-DD) instead of the run's data interval.",
        )
    },
    tags=["weather", "ingest", "bronze"],
    doc_md=__doc__,
)
def weather_ingest():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=WEATHER_DB_CONN_ID,
        sql="schema.sql",
    )

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def wait_for_api() -> PokeReturnValue:
        if weather_source() == "synthetic":
            return PokeReturnValue(is_done=True)
        return PokeReturnValue(is_done=api_is_up())

    @task
    def get_cities() -> list[dict]:
        return load_cities()

    @task(pool=API_POOL, retries=4, map_index_template="{{ city_name }}")
    def extract_city(city: dict) -> str:
        context = get_current_context()
        context["city_name"] = city["name"]          # shown as the map index label in the UI
        day = target_day(context)
        source = weather_source()

        payload = fetch_hourly(city, day, source=source)
        payload_to_rows(city, payload)               # validate now, fail fast (and retry) on a bad response

        out = RAW_DIR / f"date={day.isoformat()}" / f"{slugify(city['name'])}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        envelope = {
            "city": city,
            "day": day.isoformat(),
            "source": source,
            "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "payload": payload,
        }
        out.write_text(json.dumps(envelope), encoding="utf-8")
        return str(out)

    @task(outlets=[RAW_WEATHER_HOURLY])
    def load_to_postgres(paths: list[str]) -> dict:
        context = get_current_context()
        day = target_day(context)
        run_id = context["run_id"]

        rows, cities = [], []
        for path in paths:
            with open(path, encoding="utf-8") as f:
                envelope = json.load(f)
            cities.append(envelope["city"]["name"])
            rows += [r + (envelope["source"], run_id) for r in payload_to_rows(envelope["city"], envelope["payload"])]

        hook = PostgresHook(postgres_conn_id=WEATHER_DB_CONN_ID)
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                # Delete + insert in one transaction: re-running a day never duplicates rows
                cur.execute(
                    "DELETE FROM raw.weather_hourly WHERE observed_at::date = %s AND city = ANY(%s)",
                    (day, cities),
                )
                placeholders = ", ".join(["%s"] * (len(COLUMNS) + 2))
                cur.executemany(
                    f"INSERT INTO raw.weather_hourly ({', '.join(COLUMNS)}, source, dag_run_id) "
                    f"VALUES ({placeholders})",
                    rows,
                )
            conn.commit()
        finally:
            conn.close()

        summary = {"day": day.isoformat(), "cities": len(cities), "rows": len(rows)}
        # Attach details to the asset event (visible in the UI's Assets view)
        context["outlet_events"][RAW_WEATHER_HOURLY].extra = summary
        return summary

    paths = extract_city.expand(city=get_cities())
    create_tables >> wait_for_api() >> paths
    load_to_postgres(paths)


weather_ingest()
