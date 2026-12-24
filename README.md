# elt-lab: NYC 311 ELT Pipeline

An end-to-end ELT pipeline that pulls New York City 311 service requests from the public NYC Open Data API, lands them raw in DuckDB, transforms and tests them with dbt, publishes them to Tableau Cloud, and shows five Tableau Pulse metrics on a $15 ESP32 "Cheap Yellow Display", refreshed every morning.

Built by [Ken Payson](https://www.linkedin.com/in/ken-payson/) as a hands-on portfolio project.

![The CYD showing a NYC 311 Pulse metric](docs/cyd.jpg)

## Architecture

```
NYC Open Data API (311)
        │  extract_load.py: day-by-day extract, count reconciliation, retries
        ▼
DuckDB raw.*  (append-only, all text, plus raw.load_log audit table)
        │  dbt: staging (view) → marts (incremental fact, tables)
        ▼
DuckDB main_marts.*  (fct_requests, dim_agency, agg_daily_borough)
        │  publish_to_tableau.py: Hyper extract, row-count check, REST API publish
        ▼
Tableau Cloud data source "NYC 311 Requests"
        │  5 Tableau Pulse metric definitions
        ▼
cyd/pulse_relay_nyc.py  (Pulse REST API → compact JSON on the LAN, sparklines from DuckDB)
        │  Wi-Fi
        ▼
ESP32 Cheap Yellow Display  (cyd/pulse_cyd_dim/pulse_cyd_dim.ino)

Airflow DAG (daily, 7 AM Eastern):
  extract_load → dbt_source_freshness → dbt_build → export_for_tableau → publish_tableau
run_pipeline.sh runs the extract, dbt and CSV export by hand.
```

## Tech stack

| Layer | Tool |
|---|---|
| Extract & load | Python (`requests`, `duckdb`) |
| Warehouse | DuckDB |
| Transformation & testing | dbt (`dbt-duckdb`) |
| Orchestration | Apache Airflow 3 (`airflow/elt_lab_pipeline.py`); `run_pipeline.sh` for manual runs |
| Publishing | Tableau Hyper API + Tableau Server Client (REST API) |
| Metrics | Tableau Pulse |
| Visualization | Tableau; ESP32-2432S028R "Cheap Yellow Display" (TFT_eSPI, ArduinoJson) |
| Environment | Ubuntu on WSL; Windows Task Scheduler for auto-start |
| AI assistance | Claude Code (with every change reviewed by me) |

## Project structure

```
elt-lab/
├── extract_load.py          # extract from the 311 API, load raw into DuckDB
├── export_for_tableau.py    # export marts to CSV for Tableau
├── publish_to_tableau.py    # publish fct_requests to Tableau Cloud as a Hyper extract
├── run_pipeline.sh          # extract → dbt build → CSV export, by hand
├── start_services.sh        # starts Airflow and the CYD relay in tmux (called at logon)
├── requirements.txt
├── airflow/
│   └── elt_lab_pipeline.py  # Airflow DAG: one task per pipeline step
├── windows/
│   └── start_wsl_services.ps1  # Task Scheduler entry point: starts WSL hidden at logon
├── cyd/
│   ├── pulse_relay_nyc.py   # Pulse → LAN relay for the display
│   ├── pulse_cyd/           # display sketch
│   └── pulse_cyd_dim/       # display sketch with light-sensor auto-dim
└── dbt_project/
    ├── dbt_project.yml
    ├── profiles.yml
    ├── models/
    │   ├── staging/         # _sources.yml, stg_nyc_311__requests.sql, tests
    │   └── marts/           # fct_requests, dim_agency, agg_daily_borough, tests
    └── tests/               # singular (custom SQL) tests
```

Not committed: the DuckDB file (`warehouse.duckdb`), landed JSON (`data/`), exports, logs, and both `.env` files (Tableau personal access tokens).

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
| Staging | `stg_nyc_311__requests` | view | One typed, cleaned row per request. Reads only SUCCESS batches; dedupes the append-only raw history with `row_number()`, keeping the newest version by source `:updated_at`, then load time. Uppercases `complaint_type`, because NYC uses more than one spelling. |
| Marts | `fct_requests` | incremental (`unique_key='request_id'`, `delete+insert`) | One row per request, with `request_count` (always 1, for summing), `is_closed` and `resolution_hours`. Only processes rows loaded since the last run; updated requests replace their old row. |
| Marts | `dim_agency` | table | One row per agency. |
| Marts | `agg_daily_borough` | table | One row per created date and borough: volume, closed count, median resolution hours. |

### Data quality

dbt tests run as part of `dbt build`. If a test fails, everything downstream is skipped.

- **Generic tests:** `unique` and `not_null` on `request_id` (staging and fact; proves the dedup), `not_null` on `created_at`, `accepted_values` on borough (warn), `relationships` from `fct_requests.agency_code` to `dim_agency`, `unique` on `dim_agency.agency_code`.
- **Singular tests:** no negative resolution times; the latest successful load's logged row count matches the rows actually in raw.
- **Source freshness:** warns after 24 hours, errors after 72.
- **Load-time reconciliation:** source vs. extracted vs. loaded counts, checked per day in `extract_load.py`.
- **Publish-time reconciliation:** `publish_to_tableau.py` refuses to publish if the Hyper extract's row count differs from DuckDB's.

### Publish to Tableau Cloud (`publish_to_tableau.py`)

Exports the columns the Pulse metrics need from `fct_requests` to Parquet, builds a Hyper extract, checks its row count against DuckDB, and publishes it as **NYC 311 Requests** in overwrite mode. The data source keeps the same ID on every publish, so the Pulse definitions stay connected. Uploads retry up to three times. Tableau credentials come from `.env` (a personal access token used only for publishing).

### Tableau Pulse metrics

All five use `created_date` as the time dimension and compare the **last complete week** with the week before, because NYC's data arrives a day or two late.

| Metric | Measure | Definition filter | An increase is |
|---|---|---|---|
| 311 Requests | Sum of `request_count` | none | unfavorable |
| Closed Requests | Sum of `request_count` | `is_closed` = True | favorable |
| Avg Resolution Hours | Average of `resolution_hours` | none | unfavorable |
| Heat/Hot Water | Sum of `request_count` | `complaint_type` = HEAT/HOT WATER | unfavorable |
| Noise Complaints | Sum of `request_count` | `complaint_type` contains NOISE | unfavorable |

### Live display (`cyd/`)

- **`pulse_relay_nyc.py`** signs in to Tableau Cloud with its own personal access token, calls the Pulse insights API for each metric, and serves compact JSON at `http://<PC>:8765/metrics`. Pulse supplies the value, the change and whether that change is good or bad. The **sparkline** is the last 12 complete weeks, computed read-only from DuckDB with the same filter as each Pulse definition.
- **`pulse_cyd_dim.ino`** runs on the ESP32-2432S028R. It shows one metric at a time (name, value, a change arrow colored by sentiment, sparkline), rotates every 20 seconds, and changes metric on a tap. Its light sensor dims the backlight in a dark room; a tap wakes it.

### Orchestration (Airflow)

`airflow/elt_lab_pipeline.py` runs the pipeline as five tasks: `extract_load` → `dbt_source_freshness` → `dbt_build` → `export_for_tableau` → `publish_tableau`. If a task fails, nothing downstream runs, so Tableau and the display keep the last good data.

- **Daily at 7 AM Eastern**, after NYC's overnight data refresh, when the API was serving inconsistent copies. The start date carries the `America/New_York` time zone, so 7 AM isn't read as UTC.
- **14-day extract window:** if the PC was off for a few days, the next run fills the gap, and it re-pulls recent requests that changed (for example, closed) after they were first loaded.
- **`max_active_runs=1`:** DuckDB allows one writer, so runs never overlap.
- **`catchup=False`:** missed days aren't back-filled automatically; the 14-day window covers them.
- **2 retries, 5 minutes apart**, for the extract and the publish. dbt tasks don't retry, because a failed test needs a person. Re-running is safe because the extract skips windows already loaded successfully.
- Airflow runs in its own virtual environment. Each task calls the project's `.venv` directly.

### Auto-start

At Windows logon, Task Scheduler runs `windows/start_wsl_services.ps1` with no window. It starts WSL and calls `start_services.sh`, which launches `airflow standalone` and the relay in their own tmux sessions, skipping any that are already running.

## How to run

```bash
git clone https://github.com/kenpayson/elt-lab.git
cd elt-lab
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

./run_pipeline.sh            # extract → dbt build → CSV export (DAYS=7 by default)
python publish_to_tableau.py # needs .env with a Tableau Cloud PAT (see the script's docstring)
```

Or step by step:

```bash
python extract_load.py --days 3
cd dbt_project && dbt build && dbt source freshness && cd ..
python export_for_tableau.py   # writes exports/*.csv for Tableau
python publish_to_tableau.py   # publishes to Tableau Cloud
```

Relay (in `cyd/`, with its own `.env`):

```bash
cd cyd
python pulse_relay_nyc.py --mock   # fake data, no Tableau needed
python pulse_relay_nyc.py --list   # list Pulse definitions and metric IDs
python pulse_relay_nyc.py          # normal run
```

## What I learned

**The API can serve two versions of its data at once.** During NYC's nightly refresh, count queries and data queries can hit different copies. Early runs failed reconciliation with counts that flipped between runs, and per-day profiling showed whole days missing from the data pages even though the count query saw them. The fixes:

- Extract and reconcile **one day at a time, with retries**, and mark a batch SUCCESS only when every day reconciles.
- Have staging read **only successful batches**.
- Dedupe on the **source's `:updated_at`**, not load time, because a later pull can come from an older copy. Profiling showed `:updated_at` reflects NYC's nightly write time, which still gives the correct ordering.

**Sources rename things without telling you.** NYC used both `HEAT/HOT WATER` and `Heat/Hot Water` through November, then only the mixed-case form, so the heat sparkline dropped to zero in December. Reconciling the display against the warehouse found it, and one line in staging (`upper(trim(complaint_type))`) fixed it for every layer downstream.

**Some metrics mislead about recent periods.** Average resolution time always looks best for the most recent week, because only the quick complaints have closed so far; slow ones are still open. It's a property of the data, not a bug, but it makes the metric a poor fit for an at-a-glance display.

**Pulse counts need a numeric measure.** Pulse offers no count aggregation on a numeric ID, so the fact table carries `request_count = 1` and metrics sum it.

**Time zones still get you.** A plain `datetime` start date made the "7 AM" job run at 7 AM UTC (2 AM Eastern), back inside NYC's refresh window.

## Next steps

- Replace Avg Resolution Hours on the display with a metric that recent weeks don't skew
- dbt snapshot to track request status changes over time (SCD Type 2)
- Make staging incremental
- CI that runs `dbt build` on changed models for every pull request
- dbt docs and exposures for the Tableau dashboards and Pulse metrics
- Extend the same pattern to a Salesforce developer org

## How I use AI on this project

I use Claude Code to speed up profiling the data, drafting models and writing documentation. I review every line before committing it and verify results against the data myself.
