-- Rebuild the daily summary for every (city, day) that received new raw rows
-- since the summary was last updated, then upsert it. Re-running is safe.

WITH watermark AS (
    SELECT coalesce(max(updated_at), '-infinity'::timestamptz) AS last_update
    FROM analytics.daily_weather
),

changed_days AS (
    SELECT DISTINCT r.city, r.observed_at::date AS day
    FROM raw.weather_hourly AS r, watermark AS w
    WHERE r.loaded_at > w.last_update
)

INSERT INTO analytics.daily_weather AS d (
    city, country, day, temp_min_c, temp_max_c, temp_avg_c, humidity_avg_pct,
    precipitation_mm, wind_max_kmh, dominant_weather_code, hours_observed, updated_at
)
SELECT
    r.city,
    max(r.country)                                   AS country,
    r.observed_at::date                              AS day,
    min(r.temperature_c)                             AS temp_min_c,
    max(r.temperature_c)                             AS temp_max_c,
    round(avg(r.temperature_c), 1)                   AS temp_avg_c,
    round(avg(r.humidity_pct), 1)                    AS humidity_avg_pct,
    round(sum(r.precipitation_mm), 1)                AS precipitation_mm,
    max(r.wind_speed_kmh)                            AS wind_max_kmh,
    mode() WITHIN GROUP (ORDER BY r.weather_code)    AS dominant_weather_code,
    count(*)                                         AS hours_observed,
    now()                                            AS updated_at
FROM raw.weather_hourly AS r
JOIN changed_days AS c
  ON c.city = r.city AND c.day = r.observed_at::date
GROUP BY r.city, r.observed_at::date
ON CONFLICT (city, day) DO UPDATE SET
    country               = EXCLUDED.country,
    temp_min_c            = EXCLUDED.temp_min_c,
    temp_max_c            = EXCLUDED.temp_max_c,
    temp_avg_c            = EXCLUDED.temp_avg_c,
    humidity_avg_pct      = EXCLUDED.humidity_avg_pct,
    precipitation_mm      = EXCLUDED.precipitation_mm,
    wind_max_kmh          = EXCLUDED.wind_max_kmh,
    dominant_weather_code = EXCLUDED.dominant_weather_code,
    hours_observed        = EXCLUDED.hours_observed,
    updated_at            = EXCLUDED.updated_at;
