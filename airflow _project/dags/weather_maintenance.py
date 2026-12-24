"""
### weather_maintenance

Weekly housekeeping.

* `find_expired_partitions` → **short-circuit**: if no raw file partitions are older than the
  `raw_retention_days` Variable, the cleanup is skipped.
* `delete_expired_partitions`: removes old `data/raw/weather/date=...` folders.
  (Postgres keeps all data; only the landed JSON files are pruned.)
* `analyze_tables`: refresh Postgres planner statistics.
* `table_stats`: row counts and date ranges per table, logged and pushed to XCom.
"""

from __future__ import annotations

import shutil
from datetime import date, datetime, timedelta, timezone

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task

from include.weather.config import RAW_DIR, WEATHER_DB_CONN_ID
from include.weather.notify import task_failure_callback

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": task_failure_callback,
}


@dag(
    dag_id="weather_maintenance",
    description="Prune old raw files and refresh table statistics",
    schedule="@weekly",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["weather", "maintenance"],
    doc_md=__doc__,
)
def weather_maintenance():
    @task
    def find_expired_partitions() -> list[str]:
        retention = int(Variable.get("raw_retention_days", default=30))
        cutoff = datetime.now(timezone.utc).date() - timedelta(days=retention)
        expired = []
        if RAW_DIR.exists():
            for folder in sorted(RAW_DIR.glob("date=*")):
                try:
                    if date.fromisoformat(folder.name.removeprefix("date=")) < cutoff:
                        expired.append(str(folder))
                except ValueError:
                    continue          # ignore folders that don't follow the date=YYYY-MM-DD layout
        print(f"Retention {retention} days, cutoff {cutoff}: {len(expired)} expired partitions")
        return expired

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def anything_to_delete(expired: list[str]) -> bool:
        return bool(expired)

    @task
    def delete_expired_partitions(expired: list[str]) -> int:
        for folder in expired:
            shutil.rmtree(folder)
            print(f"Deleted {folder}")
        return len(expired)

    analyze_tables = SQLExecuteQueryOperator(
        task_id="analyze_tables",
        conn_id=WEATHER_DB_CONN_ID,
        sql="ANALYZE raw.weather_hourly; ANALYZE analytics.daily_weather; ANALYZE analytics.weather_alerts;",
        trigger_rule="none_failed",       # run even when the cleanup was skipped
    )

    @task
    def table_stats() -> dict:
        hook = PostgresHook(postgres_conn_id=WEATHER_DB_CONN_ID)
        queries = {
            "raw.weather_hourly": "SELECT count(*), min(observed_at)::date, max(observed_at)::date FROM raw.weather_hourly",
            "analytics.daily_weather": "SELECT count(*), min(day), max(day) FROM analytics.daily_weather",
            "analytics.weather_alerts": "SELECT count(*), min(day), max(day) FROM analytics.weather_alerts",
        }
        stats = {}
        for table, sql in queries.items():
            rows, first, last = hook.get_first(sql)
            stats[table] = {"rows": rows, "from": str(first), "to": str(last)}
            print(f"{table:28} {rows:>8} rows  {first} -> {last}")
        return stats

    expired = find_expired_partitions()
    deleted = delete_expired_partitions(expired)
    anything_to_delete(expired) >> deleted >> analyze_tables >> table_stats()


weather_maintenance()
