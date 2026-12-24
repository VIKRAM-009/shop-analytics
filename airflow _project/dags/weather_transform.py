"""
### weather_transform

**Asset-triggered**: runs automatically whenever `weather_ingest` updates the
`weather_raw_hourly` asset (no clock schedule).

**Flow**

1. `build_daily_summary`: upsert `analytics.daily_weather` for every city/day that got new raw rows
2. `quality_checks` task group: column checks and table checks on the summary; a failure stops the DAG
3. `detect_extreme_weather`: compare recent days with the thresholds in `cities.yaml`
4. **Branch**: `alerts.notify` when something extreme was found, else `alerts.no_alerts`
5. `build_report`: HTML report in `data/reports/`, runs after either branch, and updates the
   `weather_daily_summary` asset
"""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pendulum
from airflow.providers.common.sql.operators.sql import (
    SQLColumnCheckOperator,
    SQLExecuteQueryOperator,
    SQLTableCheckOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup, dag, task

from include.weather import notify
from include.weather.assets import DAILY_WEATHER_SUMMARY, RAW_WEATHER_HOURLY
from include.weather.config import REPORTS_DIR, WEATHER_DB_CONN_ID, load_thresholds
from include.weather.report import render_html
from include.weather.transform import classify_extremes

SUMMARY_TABLE = "analytics.daily_weather"
LOOKBACK_DAYS = 7

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": notify.task_failure_callback,
}


def _query(sql: str, params=None) -> list[dict]:
    hook = PostgresHook(postgres_conn_id=WEATHER_DB_CONN_ID)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, (float(v) if isinstance(v, Decimal) else v for v in row)))
                    for row in cur.fetchall()]
    finally:
        conn.close()


@dag(
    dag_id="weather_transform",
    description="Build the daily weather summary, check it, alert and report",
    schedule=[RAW_WEATHER_HOURLY],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=["/opt/airflow/dags/sql"],
    tags=["weather", "transform", "silver", "gold"],
    doc_md=__doc__,
)
def weather_transform():
    build_daily_summary = SQLExecuteQueryOperator(
        task_id="build_daily_summary",
        conn_id=WEATHER_DB_CONN_ID,
        sql="daily_summary.sql",
    )

    with TaskGroup("quality_checks", tooltip="Data-quality gates on the daily summary") as quality_checks:
        SQLColumnCheckOperator(
            task_id="column_checks",
            conn_id=WEATHER_DB_CONN_ID,
            table=SUMMARY_TABLE,
            column_mapping={
                "city": {"null_check": {"equal_to": 0}},
                "temp_max_c": {"max": {"leq_to": 60}, "null_check": {"equal_to": 0}},
                "temp_min_c": {"min": {"geq_to": -90}},
                "humidity_avg_pct": {"min": {"geq_to": 0}, "max": {"leq_to": 100}},
                "precipitation_mm": {"min": {"geq_to": 0}},
                "hours_observed": {"min": {"geq_to": 1}, "max": {"leq_to": 24}},
            },
        )
        SQLTableCheckOperator(
            task_id="table_checks",
            conn_id=WEATHER_DB_CONN_ID,
            table=SUMMARY_TABLE,
            checks={
                "has_rows": {"check_statement": "COUNT(*) > 0"},
                "min_not_above_max": {"check_statement": "temp_min_c <= temp_max_c"},
                "avg_between_min_max": {"check_statement": "temp_avg_c BETWEEN temp_min_c AND temp_max_c"},
            },
        )

    @task
    def detect_extreme_weather() -> list[dict]:
        thresholds = load_thresholds()
        recent = _query(
            f"SELECT * FROM {SUMMARY_TABLE} WHERE day >= (SELECT max(day) FROM {SUMMARY_TABLE}) - %s",
            (LOOKBACK_DAYS - 1,),
        )
        alerts = []
        for row in recent:
            reasons = classify_extremes(row, thresholds)
            if reasons:
                alerts.append({"city": row["city"], "day": str(row["day"]), "reasons": ", ".join(reasons)})

        if alerts:
            hook = PostgresHook(postgres_conn_id=WEATHER_DB_CONN_ID)
            hook.insert_rows(
                "analytics.weather_alerts",
                [(a["city"], a["day"], a["reasons"]) for a in alerts],
                target_fields=["city", "day", "reasons"],
                replace=True,
                replace_index=["city", "day"],
            )
        return alerts

    @task.branch
    def route_alerts(alerts: list[dict]) -> str:
        return "alerts.notify" if alerts else "alerts.no_alerts"

    @task
    def notify_extremes(alerts: list[dict]) -> int:
        notify.send("extreme_weather", {"count": len(alerts), "alerts": alerts})
        return len(alerts)

    @task(trigger_rule="none_failed_min_one_success", outlets=[DAILY_WEATHER_SUMMARY])
    def build_report(alerts: list[dict]) -> str:
        latest = _query(
            f"""SELECT DISTINCT ON (city) *
                FROM {SUMMARY_TABLE}
                ORDER BY city, day DESC"""
        )
        day = max(str(r["day"]) for r in latest)
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        out = REPORTS_DIR / f"weather_report_{day}.html"
        out.write_text(render_html(latest, alerts), encoding="utf-8")
        (REPORTS_DIR / "latest.html").write_text(out.read_text(encoding="utf-8"), encoding="utf-8")
        return str(out)

    alerts = detect_extreme_weather()
    branch = route_alerts(alerts)
    with TaskGroup("alerts", tooltip="Only one branch runs"):
        notified = notify_extremes.override(task_id="notify")(alerts)
        no_alerts = EmptyOperator(task_id="no_alerts")

    build_daily_summary >> quality_checks >> alerts
    branch >> [notified, no_alerts]
    [notified, no_alerts] >> build_report(alerts)


weather_transform()
