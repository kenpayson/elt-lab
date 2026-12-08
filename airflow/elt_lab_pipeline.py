"""
elt_lab_pipeline.py  --  Airflow 3 DAG that orchestrates Ken's elt-lab project.

Copy this file to:  ~/airflow/dags/elt_lab_pipeline.py
elt-lab location:   ~/projects/elt-lab

What it does (same steps as run_pipeline.sh, but as separate Airflow tasks):
    extract_load  ->  dbt_source_freshness  ->  dbt_build  ->  export_for_tableau

Why split run_pipeline.sh into four tasks?
    - Each step gets its own log, status colour and retry policy in the UI.
    - If dbt_build fails, you fix it and re-run ONLY dbt_build -- you don't
      re-pull the NYC 311 data.

Airflow runs in its OWN virtual environment. elt-lab keeps its own .venv
(with dbt + duckdb). The tasks below call elt-lab's .venv binaries directly,
so the two sets of dependencies never collide.
"""

from datetime import datetime, timedelta

from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

# ---- Change this if your clone lives somewhere else in WSL ------------------
ELT_LAB = "~/projects/elt-lab"
# -----------------------------------------------------------------------------

PY = f"{ELT_LAB}/.venv/bin/python"
DBT = f"{ELT_LAB}/.venv/bin/dbt"
DBT_DIR = f"{ELT_LAB}/dbt_project"

default_args = {
    "owner": "ken",
    # NYC's API is flaky during its nightly refresh -- let Airflow retry
    # instead of you re-running by hand.
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="elt_lab_pipeline",
    description="NYC 311 -> DuckDB -> dbt -> CSV for Tableau",
    schedule="0 7 * * *",            # every day 7:00 AM (after NYC's nightly refresh)
    start_date=datetime(2026, 11, 1),
    catchup=False,                   # don't back-run every missed day since Nov 1
    default_args=default_args,
    params={"days": 7},              # override when you click "Trigger" in the UI
    tags=["elt-lab", "dbt", "duckdb"],
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
)
def elt_lab_pipeline():

    extract_load = BashOperator(
        task_id="extract_load",
        # {{ params.days }} is Jinja templating -- Airflow fills it in at run time
        bash_command=f"cd {ELT_LAB} && {PY} extract_load.py --days {{{{ params.days }}}}",
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_DIR} && {DBT} source freshness",
        retries=0,                   # stale data isn't fixed by retrying
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {DBT_DIR} && {DBT} build",
        retries=0,                   # a failed dbt test needs a human, not a retry
    )

    export_for_tableau = BashOperator(
        task_id="export_for_tableau",
        bash_command=f"cd {ELT_LAB} && {PY} export_for_tableau.py",
    )

    # The >> operator sets the order (the "graph" in DAG)
    extract_load >> dbt_source_freshness >> dbt_build >> export_for_tableau


elt_lab_pipeline()
