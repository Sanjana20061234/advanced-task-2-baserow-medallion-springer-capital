"""Airflow DAG: dbt_baserow_refresh (scheduled every 10 minutes, paused by default).

Re-runs dbt silver and gold models and tests without re-extracting from Baserow.
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")


def _run_dbt(subcommand: list[str]) -> None:
    cmd = [DBT_BIN] + subcommand + ["--project-dir", DBT_PROJECT_DIR, "--profiles-dir", DBT_PROFILES_DIR, "--no-use-colors"]
    log.info("Running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.stdout:
        log.info("dbt stdout:\n%s", proc.stdout)
    if proc.stderr:
        log.warning("dbt stderr:\n%s", proc.stderr)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt failed with exit code {proc.returncode}: {' '.join(subcommand)}")


def dbt_run_silver() -> None:
    _run_dbt(["run", "--select", "path:models/silver"])


def dbt_test_silver() -> None:
    _run_dbt([
        "test",
        "--select", "path:models/silver",
        "--exclude", "assert_freshness_matches_latest_bronze", "assert_reconciliation_exact_match",
    ])


def dbt_run_gold() -> None:
    _run_dbt(["run", "--select", "path:models/gold"])


def dbt_test_gold() -> None:
    _run_dbt(["test", "--select", "source:bronze", "path:models/gold", "path:tests"])


default_args = {
    "owner": "springer-capital-data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="dbt_baserow_refresh",
    description="Periodic refresh of dbt silver and gold layers for the Baserow source (paused by default).",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    tags=["baserow", "dbt", "medallion", "refresh"],
) as dag:
    t1 = PythonOperator(task_id="dbt_run_silver", python_callable=dbt_run_silver)
    t2 = PythonOperator(task_id="dbt_test_silver", python_callable=dbt_test_silver)
    t3 = PythonOperator(task_id="dbt_run_gold", python_callable=dbt_run_gold)
    t4 = PythonOperator(task_id="dbt_test_gold", python_callable=dbt_test_gold)

    t1 >> t2 >> t3 >> t4
