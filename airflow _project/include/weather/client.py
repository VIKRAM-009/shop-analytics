"""
Open-Meteo client (https://open-meteo.com, free, no API key).

* Recent days come from the forecast API (it keeps roughly 3 months of past data).
* Older days, for backfills, come from the historical archive API.
* source="synthetic" returns realistic generated data in the same JSON shape,
  so the whole pipeline also runs offline.
"""

from __future__ import annotations

import hashlib
import math
import random
from datetime import date, datetime, timedelta, timezone

import requests

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
]
ARCHIVE_AFTER_DAYS = 60     # use the archive API for days older than this


def api_is_up(timeout: int = 10) -> bool:
    """Cheap health check used by the ingest DAG's sensor."""
    try:
        resp = requests.get(
            FORECAST_URL,
            params={"latitude": 0, "longitude": 0, "hourly": "temperature_2m", "forecast_days": 1},
            timeout=timeout,
        )
        return resp.status_code == 200
    except requests.RequestException:
        return False


def fetch_hourly(city: dict, day: date, source: str = "api", timeout: int = 30) -> dict:
    """Return Open-Meteo's hourly JSON for one city and one UTC day."""
    if source == "synthetic":
        return synthetic_payload(city, day)
    if source != "api":
        raise ValueError(f"Unknown weather source {source!r} (use 'api' or 'synthetic')")

    age_days = (datetime.now(timezone.utc).date() - day).days
    url = ARCHIVE_URL if age_days > ARCHIVE_AFTER_DAYS else FORECAST_URL
    resp = requests.get(
        url,
        params={
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "hourly": ",".join(HOURLY_VARIABLES),
            "start_date": day.isoformat(),
            "end_date": day.isoformat(),
            "timezone": "UTC",
            "wind_speed_unit": "kmh",
        },
        timeout=timeout,
    )
    resp.raise_for_status()
    return resp.json()


def synthetic_payload(city: dict, day: date) -> dict:
    """Deterministic, plausible weather: same city + day always gives the same data."""
    seed = int(hashlib.md5(f"{city['name']}|{day}".encode()).hexdigest(), 16)
    rng = random.Random(seed)

    lat = city["latitude"]
    # Seasonal swing (opposite in the southern hemisphere) around a latitude baseline
    season = math.cos(2 * math.pi * (day.timetuple().tm_yday - 196) / 365)
    if lat < 0:
        season = -season
    base = 27 - abs(lat) * 0.35 + season * (2 + abs(lat) * 0.25) + rng.uniform(-3, 3)
    rainy = rng.random() < 0.3

    times, temp, hum, precip, wind, code = [], [], [], [], [], []
    start = datetime(day.year, day.month, day.day)
    for hour in range(24):
        local_hour = (hour + round(city["longitude"] / 15)) % 24
        t = base + 5 * math.sin(2 * math.pi * (local_hour - 9) / 24) + rng.uniform(-0.8, 0.8)
        p = round(max(0.0, rng.gauss(1.2, 1.5)), 1) if rainy and rng.random() < 0.4 else 0.0
        times.append((start + timedelta(hours=hour)).strftime("%Y-%m-%dT%H:%M"))
        temp.append(round(t, 1))
        hum.append(int(min(100, max(10, 60 - (t - base) * 3 + (25 if p else 0) + rng.uniform(-8, 8)))))
        precip.append(p)
        wind.append(round(max(0.0, rng.gauss(14, 6)), 1))
        code.append(61 if p else rng.choice([0, 1, 2, 3]))

    return {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "timezone": "UTC",
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "km/h", "weather_code": "wmo code"},
        "hourly": {"time": times, "temperature_2m": temp, "relative_humidity_2m": hum,
                   "precipitation": precip, "wind_speed_10m": wind, "weather_code": code},
        "_synthetic": True,
    }
