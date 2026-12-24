# 🌦️ Weather Pipeline on Apache Airflow 3

A medium-complexity **Apache Airflow 3.4** project that collects real hourly
weather for 8 cities from the free [Open-Meteo](https://open-meteo.com) API (no API key),
loads it into Postgres, builds a daily summary, runs data-quality checks, raises
extreme-weather alerts and publishes an HTML report.

It runs locally with Docker and includes:

| Feature | Where |
|---|---|
| TaskFlow API (`@dag`, `@task`) | all DAGs |
| **Dynamic task mapping**: one task per city, from a YAML config | `weather_ingest.extract_city` |
| **Sensor** in reschedule mode | `weather_ingest.wait_for_api` |
| **Pools**: max 3 parallel API calls | `open_meteo_api` pool |
| Retries with exponential backoff, timeouts | `default_args` |
| **Assets** (data-aware scheduling between DAGs) | `weather_ingest` → `weather_transform` |
| SQL operators and Postgres hook | `create_tables`, `build_daily_summary`, loads |
| **Data-quality checks** (`SQLColumnCheckOperator`, `SQLTableCheckOperator`) | `weather_transform.quality_checks` |
| **Branching** + trigger rules | `route_alerts` → `alerts.notify` / `alerts.no_alerts` → `build_report` |
| **Task groups** | `quality_checks`, `alerts` |
| **Short-circuit** | `weather_maintenance.anything_to_delete` |
| DAG **params**, Variables, Connections from env vars | `day` param, `weather_source`, `weather_db` |
| Failure callbacks → log file / webhook | `include/weather/notify.py` |
| Idempotent loads and **backfills** | delete + insert per day, upserts |
| Custom Docker image, unit and DAG-integrity tests | `Dockerfile`, `tests/` |

---

## 🔀 How the DAGs fit together

```mermaid
flowchart LR
    subgraph ingest["weather_ingest (@daily)"]
        ct[create_tables] --> wa{{wait_for_api<br/>sensor}}
        gc[get_cities] --> ex
        wa --> ex["extract_city ×8<br/>(mapped, pool=3)"]
        ex --> ld[load_to_postgres]
    end

    ld -- "updates asset<br/>weather_raw_hourly" --> bs

    subgraph transform["weather_transform (asset-triggered)"]
        bs[build_daily_summary] --> qc["quality_checks<br/>column + table checks"]
        qc --> de[detect_extreme_weather] --> br{route_alerts}
        br --> n[alerts.notify]
        br --> na[alerts.no_alerts]
        n --> rp[build_report]
        na --> rp
    end

    subgraph maint["weather_maintenance (@weekly)"]
        fe[find_expired_partitions] --> sc{anything_to_delete} --> dl[delete_expired_partitions]
        dl --> an[analyze_tables] --> ts[table_stats]
    end

    api[(Open-Meteo API)] --> ex
    ex --> files[/data/raw/weather/date=.../*.json/]
    ld --> raw[(raw.weather_hourly)]
    bs --> daily[(analytics.daily_weather)]
    de --> alerts[(analytics.weather_alerts)]
    rp --> html[/data/reports/latest.html/]
```

**Layers:** landed JSON files (raw) → `raw.weather_hourly` (one row per city per hour)
→ `analytics.daily_weather` (one row per city per day) and `analytics.weather_alerts`.

---

## 🚀 Getting started

**Prerequisite:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) running
(Airflow doesn't run natively on Windows; Docker gives it a Linux environment).
Give Docker at least 4 GB of memory.

```powershell
cd "airflow _project"
copy .env.example .env               # optional: change settings

docker compose build                 # custom image (Airflow 3.4.1 + project packages)
docker compose up airflow-init       # first time only: set up the metadata DB and pool
docker compose up -d                 # start Airflow
```

Open **http://localhost:8080** (no login in local mode).

1. Unpause **weather_ingest**, **weather_transform** and **weather_maintenance**.
2. Trigger **weather_ingest**. When it finishes, **weather_transform** starts by itself
   (asset-triggered).
3. Open the report: `data/reports/latest.html`.

### Offline mode

No internet? Set `WEATHER_SOURCE=synthetic` in `.env` and run `docker compose up -d`.
The pipeline then uses realistic generated data with the same shape as the API.

### Backfill a date range

```powershell
docker compose exec airflow-scheduler airflow backfill create --dag-id weather_ingest --from-date 2026-11-01 --to-date 2026-11-30
```

Days older than 60 days are fetched from Open-Meteo's historical archive automatically.
To reprocess a single day, trigger `weather_ingest` with the `day` param set to `2026-12-01`.

### Query the warehouse

Postgres is exposed on port **5433** (user `weather`, password `weather_local_pw`, database `weather`):

```powershell
docker compose exec postgres psql -U weather -d weather -c "SELECT * FROM analytics.daily_weather ORDER BY day DESC, city LIMIT 10;"
```

---

## ✅ Tests

```powershell
docker compose run --rm airflow-cli bash -c "cd /opt/airflow && pytest tests -q"
```

- `tests/test_weather_logic.py`: parsing, validation, synthetic data, extreme-weather rules,
  report HTML escaping (pure Python).
- `tests/test_dag_integrity.py`: all DAGs import, carry tags, docs, owners and failure
  alerts; mapping uses the pool; transform is asset-triggered; the report runs after either branch.

---

## ⚙️ Configuration

| What | Where |
|---|---|
| Cities and extreme-weather thresholds | `include/config/cities.yaml` |
| Data source (`api` / `synthetic`) | `WEATHER_SOURCE` in `.env` → Variable `weather_source` |
| Raw file retention | Variable `raw_retention_days` (default 30) |
| Alert webhook | `ALERT_WEBHOOK_URL` in `.env` |
| Warehouse connection | `AIRFLOW_CONN_WEATHER_DB` in `docker-compose.yaml` |
| API concurrency | pool `open_meteo_api` (3 slots, created by `airflow-init`) |

Alerts (task failures and extreme weather) are always written to `data/alerts/alerts.log`.

---

## 📁 Project structure

```
airflow _project/
├── dags/
│   ├── weather_ingest.py        # API -> raw files -> raw.weather_hourly
│   ├── weather_transform.py     # summary, quality checks, alerts, report
│   ├── weather_maintenance.py   # retention cleanup, ANALYZE, stats
│   └── sql/                     # schema.sql, daily_summary.sql
├── include/
│   ├── config/cities.yaml
│   └── weather/                 # client, transform, notify, report, assets
├── tests/
├── docker/postgres-init/        # creates the "weather" database
├── docker-compose.yaml  Dockerfile  requirements.txt  .env.example
└── data/  logs/                 # created at run time (git-ignored)
```

## 🛑 Stop / reset

```powershell
docker compose down          # stop (data kept)
docker compose down -v       # stop and delete the Postgres volume (full reset)
```

> Local-development setup only: the UI has no login and the secrets are placeholders.
> For production, use a real auth manager, set secrets, and run a proper executor.
