# elt-lab: NYC 311 ELT Pipeline

An end-to-end ELT pipeline that pulls New York City 311 service requests from the public NYC Open Data API, lands them raw in DuckDB, transforms and tests them with dbt, and serves analytics-ready models to Tableau.

Built by [Ken Payson](https://www.linkedin.com/in/ken-payson/) as a hands-on portfolio project.

## Architecture

```
NYC Open Data API (311)
        │  extract_load.py: day-by-day extract, count reconciliation, retries
        ▼
DuckDB raw.*  (append-only, all text, plus raw.load_log audit table)
        │  dbt: staging (view) → marts (incremental fact, tables)
        ▼
DuckDB main_marts.*  (fct_requests, dim_agency, agg_daily_borough)
        │  export_for_tableau.py
        ▼
Tableau dashboards

Airflow DAG (daily, 7 AM ET): extract_load → dbt_source_freshness → dbt_build → export_for_tableau
run_pipeline.sh runs the same steps by hand.
```

## Tech stack

| Layer | Tool |
|---|---|
| Extract & load | Python (`requests`, `duckdb`) |
| Warehouse | DuckDB |
| Transformation & testing | dbt (`dbt-duckdb`) |
| Orchestration | Apache Airflow 3 (`airflow/elt_lab_pipeline.py`); `run_pipeline.sh` for manual runs |
| Visualization | Tableau |
| Environment | Ubuntu on WSL |
| AI assistance | Claude Code (with every change reviewed by me) |

## Project structure

```
elt-lab/
├── extract_load.py          # extract from the 311 API, load raw into DuckDB
├── export_for_tableau.py    # export marts to CSV for Tableau
├── run_pipeline.sh          # orchestrates extract → dbt build → export
├── airflow/
│   └── elt_lab_pipeline.py  # Airflow DAG: one task per pipeline step
├── requirements.txt
└── dbt_project/
    ├── dbt_project.yml
    ├── profiles.yml
    ├── models/
    │   ├── staging/         # _sources.yml, stg_nyc_311__requests.sql, tests
    │   └── marts/           # fct_requests, dim_agency, agg_daily_borough, tests
    └── tests/               # singular (custom SQL) tests
```

The DuckDB file (`warehouse.duckdb`), landed JSON (`data/`) and exports are not committed.

## How it works

### Extract & load (`extract_load.py`)

- Pulls one day at a time. For each day it counts the rows at the source, extracts them, counts again, and **retries the day if the counts don't match**.
- Lands each API page as a raw JSON file, then loads the files into `raw.nyc_311_requests` with **every column as text**. Typing happens in dbt.
- Captures the source's own last-updated time (Socrata's `:updated_at`) so dbt can tell which version of a request is newest.
- Writes one row per run to `raw.load_log`: window, source count, extracted count, loaded count, SUCCESS/FAILED. A window that already loaded successfully is skipped, so re-running is safe.

```bash
python extract_load.py --days 3
python extract_load.py --start 2026-11-19 --end 2026-11-22   # end date is exclusive
```

### Transform (dbt)

| Layer | Model | Materialization | Grain / purpose |
|---|---|---|---|
| Staging | `stg_nyc_311__requests` | view | One typed, cleaned row per request. Reads only SUCCESS batches; dedupes the append-only raw history with `row_number()`, keeping the newest version by source `:updated_at`, then load time. |
| Marts | `fct_requests` | incremental (`unique_key='request_id'`, `delete+insert`) | One row per request, with `is_closed` and `resolution_hours`. Only processes rows loaded since the last run; updated requests replace their old row. |
| Marts | `dim_agency` | table | One row per agency. |
| Marts | `agg_daily_borough` | table | One row per created date and borough: volume, closed count, median resolution hours. |

### Data quality

dbt tests run as part of `dbt build`. If a test fails, everything downstream is skipped.

- **Generic tests:** `unique` and `not_null` on `request_id` (staging and fact; proves the dedup), `not_null` on `created_at`, `accepted_values` on borough (warn), `relationships` from `fct_requests.agency_code` to `dim_agency`, `unique` on `dim_agency.agency_code`.
- **Singular tests:** no negative resolution times; the latest successful load's logged row count matches the rows actually in raw.
- **Source freshness:** warns after 24 hours, errors after 72.
- **Load-time reconciliation:** source vs. extracted vs. loaded counts, checked per day in `extract_load.py`.

### Orchestration (Airflow)

`airflow/elt_lab_pipeline.py` runs the pipeline as four tasks: `extract_load` → `dbt_source_freshness` → `dbt_build` → `export_for_tableau`. If a task fails, nothing downstream runs, so Tableau keeps the last good data.

- **Daily at 7 AM ET**, after NYC's overnight data refresh, when the API was serving inconsistent copies.
- **`max_active_runs=1`:** DuckDB allows one writer, so runs never overlap.
- **`catchup=False`:** missed days aren't back-filled automatically.
- **1 retry after 5 minutes.** Re-running is safe because the extract skips windows already loaded successfully.
- Airflow runs in its own virtual environment. Each task activates the project's `.venv` before running.

To run locally: copy the DAG into `~/airflow/dags/`, start `airflow standalone`, and trigger `elt_lab_pipeline` at http://localhost:8080.

## How to run

```bash
git clone https://github.com/kenpayson/elt-lab.git
cd elt-lab
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

./run_pipeline.sh            # extract → dbt build → export (DAYS=7 by default)
```

Or step by step:

```bash
python extract_load.py --days 3
cd dbt_project && dbt build && dbt source freshness && cd ..
python export_for_tableau.py   # writes exports/*.csv for Tableau
```

## What I learned

The NYC API serves more than one copy of the dataset during its nightly refresh, and count queries and data queries can hit different copies. Early runs failed reconciliation with counts that flipped between runs. Profiling per day showed whole days missing from the data pages even though the count query saw them. The fixes:

- Extract and reconcile **one day at a time, with retries**, and mark a batch SUCCESS only when every day reconciles.
- Have staging read **only successful batches**.
- Dedupe on the **source's `:updated_at`**, not load time, because a later pull can come from an older copy. Profiling showed `:updated_at` reflects NYC's nightly write time, which still gives the correct ordering.

## Next steps

- dbt snapshot to track request status changes over time (SCD Type 2)
- Make staging incremental
- CI that runs `dbt build` on changed models for every pull request
- dbt docs and exposures for the Tableau dashboards
- Extend the same pattern to a Salesforce developer org

## How I use AI on this project

I use Claude Code to speed up profiling the data, drafting models and writing documentation. I review every line before committing it and verify results against the data myself.
