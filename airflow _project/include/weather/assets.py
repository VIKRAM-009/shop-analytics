"""Airflow Assets that connect the DAGs (data-aware scheduling)."""

from airflow.sdk import Asset

# Updated by weather_ingest; its update triggers weather_transform.
RAW_WEATHER_HOURLY = Asset("weather_raw_hourly")

# Updated by weather_transform after the summary passes its quality checks.
DAILY_WEATHER_SUMMARY = Asset("weather_daily_summary")
