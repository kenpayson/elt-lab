"""
PUBLISH: send fct_requests from DuckDB to Tableau Cloud as a published data source,
so Tableau Pulse metrics (and the CYD) can use the NYC 311 data.

Steps: DuckDB -> exports/fct_requests.parquet -> fct_requests.hyper -> Tableau Cloud
(overwrite mode, so Pulse definitions keep pointing at the same data source).

Config comes from .env next to this script (fails loudly if anything is missing):
  TABLEAU_SERVER=https://10ax.online.tableau.com
  TABLEAU_SITE=kenpayson111
  TABLEAU_PAT_NAME=elt-lab-publish        # its OWN PAT, not cyd-relay
  TABLEAU_PAT_SECRET=...
  TABLEAU_PROJECT=elt-lab                 # must already exist on the site
  TABLEAU_DATASOURCE=NYC 311 Requests

Run:  python publish_to_tableau.py
"""
import os
import sys
import time
from pathlib import Path

import duckdb
import tableauserverclient as TSC
from tableauhyperapi import (
    Connection, CreateMode, HyperProcess, Telemetry, escape_string_literal,
)

PROJECT_DIR = Path(__file__).resolve().parent
DB_PATH = PROJECT_DIR / "warehouse.duckdb"
OUT_DIR = PROJECT_DIR / "exports"
PARQUET = OUT_DIR / "fct_requests.parquet"
HYPER = OUT_DIR / "fct_requests.hyper"

# Only what the Pulse metrics and their filters need. A smaller file uploads
# faster and is less likely to hit network errors on a long transfer.
COLUMNS = ["request_id", "request_count", "created_date", "created_at", "closed_at", "agency_code",
           "complaint_type", "status", "borough", "is_closed", "resolution_hours"]

REQUIRED = ["TABLEAU_SERVER", "TABLEAU_SITE", "TABLEAU_PAT_NAME",
            "TABLEAU_PAT_SECRET", "TABLEAU_PROJECT", "TABLEAU_DATASOURCE"]


def load_env():
    env_file = PROJECT_DIR / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(), val.split(" #")[0].strip().strip('"'))
    missing = [k for k in REQUIRED if not os.environ.get(k)]
    if missing:
        sys.exit(f"Missing config in .env: {', '.join(missing)}")
    return {k: os.environ[k] for k in REQUIRED}


def export_parquet() -> int:
    OUT_DIR.mkdir(exist_ok=True)
    con = duckdb.connect(str(DB_PATH), read_only=True)
    cols = ", ".join(COLUMNS)
    con.execute(f"COPY (SELECT {cols} FROM main_marts.fct_requests) TO '{PARQUET}' (FORMAT parquet)")
    n = con.execute("SELECT count(*) FROM main_marts.fct_requests").fetchone()[0]
    con.close()
    return n


def build_hyper() -> int:
    with HyperProcess(telemetry=Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper:
        with Connection(hyper.endpoint, str(HYPER), CreateMode.CREATE_AND_REPLACE) as conn:
            conn.execute_command('CREATE SCHEMA "Extract"')
            conn.execute_command(
                'CREATE TABLE "Extract"."Extract" AS '
                f"(SELECT * FROM external({escape_string_literal(str(PARQUET))}))"
            )
            return conn.execute_scalar_query('SELECT COUNT(*) FROM "Extract"."Extract"')


def publish(cfg) -> str:
    auth = TSC.PersonalAccessTokenAuth(cfg["TABLEAU_PAT_NAME"], cfg["TABLEAU_PAT_SECRET"],
                                       site_id=cfg["TABLEAU_SITE"])
    server = TSC.Server(cfg["TABLEAU_SERVER"], use_server_version=True)
    with server.auth.sign_in(auth):
        project = next((p for p in TSC.Pager(server.projects)
                        if p.name == cfg["TABLEAU_PROJECT"]), None)
        if project is None:
            sys.exit(f"Project '{cfg['TABLEAU_PROJECT']}' not found on the site. Create it first.")
        for attempt in range(1, 4):  # uploads can fail on a flaky connection; retry
            try:
                item = TSC.DatasourceItem(project.id, name=cfg["TABLEAU_DATASOURCE"])
                item = server.datasources.publish(item, str(HYPER),
                                                  mode=TSC.Server.PublishMode.Overwrite)
                return item.id
            except Exception as exc:
                if attempt == 3:
                    raise
                print(f"Upload attempt {attempt} failed ({type(exc).__name__}); retrying in 20s...")
                time.sleep(20)


def main():
    cfg = load_env()
    duck_n = export_parquet()
    hyper_n = build_hyper()
    if duck_n != hyper_n:  # reconcile, same as the extract step
        sys.exit(f"Row count mismatch: DuckDB={duck_n}, Hyper={hyper_n}. Not publishing.")
    size_mb = HYPER.stat().st_size / 1e6
    print(f"Built {HYPER.name}: {hyper_n} rows, {size_mb:.1f} MB (matches DuckDB).")
    ds_id = publish(cfg)
    print(f"Published '{cfg['TABLEAU_DATASOURCE']}' to project '{cfg['TABLEAU_PROJECT']}' (id {ds_id}).")


if __name__ == "__main__":
    main()
