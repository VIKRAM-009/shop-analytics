# 🛒 Shop Analytics

An end-to-end **dbt** project that turns raw e-commerce data (customers, orders, order items, products and payments) into clean, tested and documented analytics tables.

It runs entirely on your machine with **[DuckDB](https://duckdb.org/)**, so you don't need a database server or cloud account. Clone it, install it and run `dbt build`.

![dbt](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-local-FFF000?logo=duckdb&logoColor=black)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)

---

## 📋 Table of contents

- [What it does](#-what-it-does)
- [Data lineage](#-data-lineage)
- [Project structure](#-project-structure)
- [Getting started](#-getting-started)
- [Models](#-models)
- [Testing](#-testing)
- [dbt features shown](#-dbt-features-shown)
- [Common commands](#-common-commands)
- [Using another database](#-using-another-database)

---

## 🎯 What it does

The project answers everyday business questions for an online shop:

| Question | Model |
|---|---|
| How much revenue did we make each day and month to date? | `fct_daily_revenue` |
| Which product categories sell best each month? | `fct_monthly_revenue_by_category` |
| Who are our most valuable customers? | `dim_customers` (lifetime value and tier) |
| Which products are top sellers? | `dim_products` (units, sales and rank) |
| Was every completed order fully paid? | `assert_payments_match_order_totals` test |

---

## 🔀 Data lineage

```mermaid
flowchart LR
    subgraph Raw["Seeds (raw)"]
        rc[raw_customers]
        ro[raw_orders]
        roi[raw_order_items]
        rp[raw_products]
        rpay[raw_payments]
    end

    subgraph Staging
        sc[stg_customers]
        so[stg_orders]
        soi[stg_order_items]
        sp[stg_products]
        spay[stg_payments]
    end

    subgraph Intermediate
        ioi[int_order_items_enriched]
        ipay[int_payments_pivoted_to_orders]
    end

    subgraph Core["Marts: core"]
        fo[fct_orders]
        foi[fct_order_items]
        dc[dim_customers]
        dp[dim_products]
    end

    subgraph Finance["Marts: finance"]
        fdr[fct_daily_revenue]
        fmr[fct_monthly_revenue_by_category]
    end

    rc --> sc
    ro --> so
    roi --> soi
    rp --> sp
    rpay --> spay

    soi --> ioi
    sp --> ioi
    spay --> ipay

    so --> fo
    ioi --> fo
    ipay --> fo
    ioi --> foi
    so --> foi

    sc --> dc
    fo --> dc
    sp --> dp
    foi --> dp

    fo --> fdr
    fo --> fmr
    foi --> fmr

    fdr --> dash([📊 Revenue Dashboard])
    fmr --> dash
    dc --> dash
```

Run `dbt docs serve` to explore the interactive lineage graph.

---

## 📁 Project structure

```
shop_analytics/
├── dbt_project.yml          # Project config: materializations, schemas, vars
├── profiles.yml             # DuckDB connection (dev and prod targets)
├── requirements.txt         # Python dependencies
├── seeds/                   # Sample raw data (CSV)
├── models/
│   ├── staging/             # Views: rename, cast and clean (1:1 with raw tables)
│   ├── intermediate/        # Ephemeral: reusable joins and pivots
│   └── marts/
│       ├── core/            # Facts and dimensions
│       └── finance/         # Revenue reporting and the dashboard exposure
├── macros/                  # Reusable Jinja/SQL helpers
├── snapshots/               # Price history (SCD type 2)
├── tests/
│   ├── generic/             # Custom reusable tests
│   └── *.sql                # Singular (business-rule) tests
└── analyses/                # Ad-hoc SQL, compiled but not built
```

---

## 🚀 Getting started

### Prerequisites

- Python **3.10+**
- Git

### 1. Clone and install

```bash
git clone https://github.com/<your-username>/shop-analytics.git
cd shop-analytics

python -m venv .venv
```

Activate the virtual environment:

```powershell
# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1
```
```bash
# macOS / Linux
source .venv/bin/activate
```

Install the dependencies:

```bash
pip install -r requirements.txt
```

### 2. Point dbt at the bundled profile

```powershell
# Windows (PowerShell)
$env:DBT_PROFILES_DIR = "."
```
```bash
# macOS / Linux
export DBT_PROFILES_DIR=.
```

### 3. Build everything

```bash
dbt debug     # check the setup and connection
dbt build     # load seeds, build models, take the snapshot and run all tests
```

The build creates `shop_analytics.duckdb` in the project folder.

### 4. Explore the docs

```bash
dbt docs generate
dbt docs serve    # opens http://localhost:8080
```

---

## 🧱 Models

### Staging (`view`)

| Model | Description |
|---|---|
| `stg_customers` | Trimmed names, lower-case emails, upper-case country codes |
| `stg_orders` | Typed order dates, normalized statuses |
| `stg_order_items` | One row per line item |
| `stg_products` | Prices converted from cents to currency |
| `stg_payments` | Amounts converted from cents, typed timestamps |

### Intermediate (`ephemeral`)

| Model | Description |
|---|---|
| `int_order_items_enriched` | Line items joined to products, with line totals |
| `int_payments_pivoted_to_orders` | Payments per order, pivoted by method (card, UPI, PayPal, gift card) |

### Marts

| Model | Type | Description |
|---|---|---|
| `fct_orders` | table | One row per order: totals, payment breakdown and `is_revenue_order` flag |
| `fct_order_items` | **incremental** | One row per line item; later runs load only new orders |
| `dim_customers` | table | Customer profile, order history, lifetime value and tier (gold, silver, bronze, prospect) |
| `dim_products` | table | Product catalogue with units sold, gross sales and sales rank |
| `fct_daily_revenue` | table | Daily orders, customers, revenue, average order value and month-to-date total |
| `fct_monthly_revenue_by_category` | table | Monthly units and revenue per category |

> Orders with the statuses in `var('excluded_order_statuses')` (`cancelled` and `returned` by default) are excluded from revenue. Change the list in `dbt_project.yml`.

---

## ✅ Testing

The project runs **45 tests** on every `dbt build`:

| Kind | Examples |
|---|---|
| **Built-in generic** | `unique`, `not_null`, `accepted_values`, `relationships` |
| **Custom generic** | `is_positive` (with an `allow_zero` option), `unique_combination` |
| **Singular** | Completed orders are fully paid; no orders before the shop opened |
| **Unit test** | `test_customer_tier_logic` checks the tier rules against fixed input rows |

---

## 🧰 dbt features shown

- **Seeds** with explicit column types
- **Layered modelling**: staging → intermediate → marts
- **Materializations**: view, ephemeral, table, incremental
- **Jinja**: loops (payment pivot), project variables, `is_incremental()`
- **Macros**: `cents_to_currency`, `surrogate_key` and a custom `generate_schema_name` (dev vs prod schemas)
- **Snapshots**: SCD type 2 history of product prices
- **Data tests and unit tests**
- **Exposures**: the revenue dashboard appears in the lineage graph
- **Analyses**: ad-hoc SQL compiled with `ref()`
- **Documentation**: every model and key column is described in YAML

---

## 💻 Common commands

```bash
dbt build                                   # everything, in dependency order
dbt run --select staging                    # one folder
dbt run --select +dim_customers             # a model and everything upstream
dbt run --select fct_orders+                # a model and everything downstream
dbt test --select fct_orders                # tests for one model
dbt test --select test_type:unit            # unit tests only
dbt show --select dim_customers --limit 10  # preview results
dbt snapshot                                # record product changes
dbt run --full-refresh -s fct_order_items   # rebuild the incremental model
dbt build --target prod                     # build into shop_analytics_prod.duckdb
dbt clean                                   # delete target/ and dbt_packages/
```

---

## 🔌 Using another database

1. Install the adapter, for example `pip install dbt-snowflake`, `dbt-bigquery` or `dbt-postgres`.
2. Add a target for it in `profiles.yml`.
3. Check the few DuckDB-specific functions (`md5`, `date_trunc`, `decimal` casts) and adjust them for your database if needed.

---

## 📄 License

This project is free to use for learning and as a starting template.
