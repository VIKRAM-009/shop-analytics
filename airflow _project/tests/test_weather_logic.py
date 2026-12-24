"""Unit tests for include/weather: no Airflow, database or network needed."""

from datetime import date, datetime, timezone

import pytest

from include.weather.client import synthetic_payload
from include.weather.config import load_cities, load_thresholds, slugify
from include.weather.dates import target_day
from include.weather.report import render_html
from include.weather.transform import PayloadError, classify_extremes, payload_to_rows

LONDON = {"name": "London", "country": "GB", "latitude": 51.5, "longitude": -0.13}


def test_cities_config_is_valid():
    cities = load_cities()
    assert len(cities) >= 1
    for c in cities:
        assert {"name", "country", "latitude", "longitude"} <= c.keys()
        assert -90 <= c["latitude"] <= 90 and -180 <= c["longitude"] <= 180
    assert {"heat_c", "cold_c", "wind_kmh", "precipitation_mm"} <= load_thresholds().keys()


def test_slugify():
    assert slugify("New York") == "new_york"
    assert slugify("  São Paulo! ") == "s_o_paulo"


def test_synthetic_payload_is_deterministic_and_complete():
    a = synthetic_payload(LONDON, date(2026, 7, 1))
    b = synthetic_payload(LONDON, date(2026, 7, 1))
    assert a == b
    assert len(a["hourly"]["time"]) == 24
    assert a["hourly"]["time"][0] == "2026-07-01T00:00"


def test_synthetic_seasons_follow_hemisphere():
    sydney = {"name": "Sydney", "country": "AU", "latitude": -33.9, "longitude": 151.2}

    def avg(city, d):
        temps = synthetic_payload(city, d)["hourly"]["temperature_2m"]
        return sum(temps) / len(temps)

    july, january = date(2026, 7, 15), date(2026, 1, 15)
    assert avg(LONDON, july) > avg(LONDON, january)
    assert avg(sydney, january) > avg(sydney, july)


def test_payload_to_rows_parses_every_hour():
    rows = payload_to_rows(LONDON, synthetic_payload(LONDON, date(2026, 3, 10)))
    assert len(rows) == 24
    city, country, observed_at, *_ = rows[0]
    assert (city, country) == ("London", "GB")
    assert observed_at.isoformat() == "2026-03-10T00:00:00"


def test_payload_to_rows_skips_null_hours():
    payload = synthetic_payload(LONDON, date(2026, 3, 10))
    payload["hourly"]["temperature_2m"][5] = None
    assert len(payload_to_rows(LONDON, payload)) == 23


@pytest.mark.parametrize("breakage", ["no_hourly", "missing_field", "uneven", "empty"])
def test_payload_to_rows_rejects_bad_responses(breakage):
    payload = synthetic_payload(LONDON, date(2026, 3, 10))
    if breakage == "no_hourly":
        del payload["hourly"]
    elif breakage == "missing_field":
        del payload["hourly"]["precipitation"]
    elif breakage == "uneven":
        payload["hourly"]["wind_speed_10m"].pop()
    else:
        payload["hourly"] = {k: [] for k in payload["hourly"]}
    with pytest.raises(PayloadError):
        payload_to_rows(LONDON, payload)


def test_classify_extremes():
    t = {"heat_c": 35, "cold_c": -10, "wind_kmh": 60, "precipitation_mm": 50}
    normal = {"temp_max_c": 20, "temp_min_c": 10, "wind_max_kmh": 15, "precipitation_mm": 0}
    assert classify_extremes(normal, t) == []

    stormy_heatwave = {"temp_max_c": 41.2, "temp_min_c": 28, "wind_max_kmh": 75, "precipitation_mm": 2}
    reasons = classify_extremes(stormy_heatwave, t)
    assert len(reasons) == 2 and reasons[0].startswith("heat") and reasons[1].startswith("wind")


def test_report_escapes_html():
    row = {"city": "<script>", "country": "XX", "day": "2026-12-01", "temp_min_c": 1, "temp_max_c": 2,
           "temp_avg_c": 1.5, "precipitation_mm": 0, "wind_max_kmh": 5, "dominant_weather_code": 0}
    out = render_html([row], [])
    assert "<script>" not in out and "&lt;script&gt;" in out
    assert "No extreme weather detected" in out


def test_target_day():
    midnight = datetime(2026, 12, 24, tzinfo=timezone.utc)
    # Airflow 3 default @daily: interval [D, D] -> process D-1
    assert target_day({"data_interval_start": midnight, "data_interval_end": midnight}) == date(2026, 12, 23)
    # Classic data-interval timetable: [D-1, D] -> process D-1
    assert target_day({"data_interval_start": datetime(2026, 12, 23, tzinfo=timezone.utc),
                       "data_interval_end": midnight}) == date(2026, 12, 23)
    # Explicit param wins
    assert target_day({"params": {"day": "2026-11-05"}, "data_interval_end": midnight}) == date(2026, 11, 5)
    # Manual run without a logical date: yesterday
    assert target_day({}) < datetime.now(timezone.utc).date()
