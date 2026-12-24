"""Turn Open-Meteo JSON into validated rows for raw.weather_hourly."""

from __future__ import annotations

from datetime import datetime

REQUIRED = ["time", "temperature_2m", "relative_humidity_2m", "precipitation",
            "wind_speed_10m", "weather_code"]

COLUMNS = ["city", "country", "observed_at", "temperature_c", "humidity_pct",
           "precipitation_mm", "wind_speed_kmh", "weather_code"]


class PayloadError(ValueError):
    """The API response is not in the expected shape."""


def payload_to_rows(city: dict, payload: dict) -> list[tuple]:
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise PayloadError(f"{city['name']}: response has no 'hourly' block")

    missing = [k for k in REQUIRED if k not in hourly]
    if missing:
        raise PayloadError(f"{city['name']}: missing hourly fields {missing}")

    lengths = {k: len(hourly[k]) for k in REQUIRED}
    if len(set(lengths.values())) != 1:
        raise PayloadError(f"{city['name']}: hourly arrays have different lengths {lengths}")
    if lengths["time"] == 0:
        raise PayloadError(f"{city['name']}: response contains no hours")

    rows = []
    for i, ts in enumerate(hourly["time"]):
        temp = hourly["temperature_2m"][i]
        if temp is None:          # the API returns null for hours it has no data for yet
            continue
        rows.append((
            city["name"],
            city["country"],
            datetime.fromisoformat(ts),
            temp,
            hourly["relative_humidity_2m"][i],
            hourly["precipitation"][i] or 0.0,
            hourly["wind_speed_10m"][i],
            hourly["weather_code"][i],
        ))
    return rows


def classify_extremes(day_row: dict, thresholds: dict) -> list[str]:
    """Return the reasons a daily summary counts as extreme weather (empty = normal)."""
    reasons = []
    if day_row["temp_max_c"] is not None and day_row["temp_max_c"] >= thresholds["heat_c"]:
        reasons.append(f"heat {day_row['temp_max_c']}°C")
    if day_row["temp_min_c"] is not None and day_row["temp_min_c"] <= thresholds["cold_c"]:
        reasons.append(f"cold {day_row['temp_min_c']}°C")
    if day_row["wind_max_kmh"] is not None and day_row["wind_max_kmh"] >= thresholds["wind_kmh"]:
        reasons.append(f"wind {day_row['wind_max_kmh']} km/h")
    if day_row["precipitation_mm"] is not None and day_row["precipitation_mm"] >= thresholds["precipitation_mm"]:
        reasons.append(f"rain {day_row['precipitation_mm']} mm")
    return reasons
