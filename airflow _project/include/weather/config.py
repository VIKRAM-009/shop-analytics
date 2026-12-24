"""Project paths and configuration loading."""

from __future__ import annotations

import os
import re
from functools import lru_cache
from pathlib import Path

import yaml

# Inside the containers the project lives in /opt/airflow; locally (unit tests)
# fall back to the repository root.
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", Path(__file__).resolve().parents[2]))
INCLUDE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = AIRFLOW_HOME / "data"
RAW_DIR = DATA_DIR / "raw" / "weather"
REPORTS_DIR = DATA_DIR / "reports"
ALERTS_DIR = DATA_DIR / "alerts"
CITIES_FILE = INCLUDE_DIR / "config" / "cities.yaml"

WEATHER_DB_CONN_ID = "weather_db"
API_POOL = "open_meteo_api"


@lru_cache(maxsize=1)
def _load() -> dict:
    with CITIES_FILE.open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_cities() -> list[dict]:
    cities = _load()["cities"]
    names = [c["name"] for c in cities]
    if len(names) != len(set(names)):
        raise ValueError(f"Duplicate city names in {CITIES_FILE}")
    return cities


def load_thresholds() -> dict:
    return _load()["thresholds"]


def slugify(name: str) -> str:
    """'New York' -> 'new_york' (safe for file names)."""
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
