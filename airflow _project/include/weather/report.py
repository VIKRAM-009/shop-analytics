"""Render the daily HTML weather report."""

from __future__ import annotations

import html
from datetime import datetime, timezone

WMO_DESCRIPTIONS = {
    0: "Clear", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast", 45: "Fog", 48: "Rime fog",
    51: "Light drizzle", 53: "Drizzle", 55: "Dense drizzle", 61: "Light rain", 63: "Rain",
    65: "Heavy rain", 71: "Light snow", 73: "Snow", 75: "Heavy snow", 80: "Rain showers",
    81: "Rain showers", 82: "Violent showers", 95: "Thunderstorm", 96: "Thunderstorm, hail",
    99: "Thunderstorm, hail",
}


def describe(code) -> str:
    return WMO_DESCRIPTIONS.get(code, f"Code {code}") if code is not None else "-"


def render_html(latest: list[dict], alerts: list[dict]) -> str:
    def cell(v):
        return f"<td>{html.escape(str(v))}</td>"

    rows = "\n".join(
        "<tr>" + cell(r["city"]) + cell(r["country"]) + cell(r["day"])
        + cell(r["temp_min_c"]) + cell(r["temp_max_c"]) + cell(r["temp_avg_c"])
        + cell(r["precipitation_mm"]) + cell(r["wind_max_kmh"]) + cell(describe(r["dominant_weather_code"]))
        + "</tr>"
        for r in latest
    )
    alert_items = "\n".join(
        f"<li><b>{html.escape(a['city'])}</b> on {a['day']}: {html.escape(a['reasons'])}</li>" for a in alerts
    ) or "<li>No extreme weather detected.</li>"

    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Weather report</title>
<style>
 body {{ font-family: system-ui, sans-serif; margin: 2rem; color: #1f2937; }}
 table {{ border-collapse: collapse; width: 100%; }}
 th, td {{ border-bottom: 1px solid #e5e7eb; padding: .45rem .6rem; text-align: left; }}
 th {{ background: #f3f4f6; }}
 .alerts {{ background: #fef2f2; border-left: 4px solid #dc2626; padding: .6rem 1.2rem; }}
</style></head>
<body>
<h1>Daily weather report</h1>
<p>Generated {generated} by the <code>weather_transform</code> DAG.</p>
<h2>Extreme weather</h2>
<ul class="alerts">{alert_items}</ul>
<h2>Latest day per city</h2>
<table>
<tr><th>City</th><th>Country</th><th>Day</th><th>Min °C</th><th>Max °C</th><th>Avg °C</th>
<th>Rain mm</th><th>Max wind km/h</th><th>Conditions</th></tr>
{rows}
</table>
</body></html>
"""
