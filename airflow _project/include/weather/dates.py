"""Which UTC day a DAG run should process."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone


def target_day(context) -> date:
    """
    1. The `day` param, when given (manual reprocessing).
    2. Otherwise the last complete day before the run's data_interval_end.
       Airflow 3's default "@daily" timetable gives a scheduled run at D 00:00 an
       interval of [D 00:00, D 00:00]; the classic data-interval timetable gives
       [D-1 00:00, D 00:00]. Both mean "process D-1", the last full day.
    3. Manual runs without a logical date: yesterday (UTC).
    """
    override = (context.get("params") or {}).get("day")
    if override:
        return date.fromisoformat(str(override))
    end = context.get("data_interval_end")
    if end is not None:
        return (end - timedelta(days=1)).date()
    return (datetime.now(timezone.utc) - timedelta(days=1)).date()
