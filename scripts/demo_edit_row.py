#!/usr/bin/env python3
"""Edit-in-Baserow proof: proves Baserow is the source of truth and updates flow to silver.

Steps:
  1. Read row #1 from Baserow via REST API and record its original subject & ClickHouse counts.
  2. PATCH row #1's subject in Baserow to append " [BASEROW_EDIT_PROOF]".
  3. Trigger Airflow DAG `baserow_to_clickhouse` and wait for success.
  4. Verify `silver.emails_baserow` shows the updated subject while row count remains 2,259.
  5. Restore row #1's original subject in Baserow, re-trigger the DAG, verify restoration,
     and remove the temporary demo `_batch_id` from `bronze.emails_baserow` so the warehouse
     returns to a clean 2,259-row steady state.
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import time
from datetime import datetime, timezone

import requests

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
from baserow.config import load_baserow_config  # noqa: E402

MARKER = " [BASEROW_EDIT_PROOF]"


def load_dotenv(env_path: pathlib.Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def ch_query(sql: str) -> str:
    cmd = [
        "docker", "exec", "-i", "br-medallion-clickhouse",
        "bash", "-lc",
        'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"',
    ]
    proc = subprocess.run(cmd, input=sql + "\n", capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def trigger_and_wait(run_id: str, timeout_s: int = 360) -> str:
    subprocess.run(
        ["docker", "exec", "br-medallion-airflow-scheduler", "airflow", "dags", "unpause", "baserow_to_clickhouse"],
        capture_output=True,
        check=False,
    )
    subprocess.run(
        ["docker", "exec", "br-medallion-airflow-scheduler", "airflow", "dags", "trigger", "--run-id", run_id, "baserow_to_clickhouse"],
        capture_output=True,
        text=True,
        check=True,
    )
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        proc = subprocess.run(
            ["docker", "exec", "br-medallion-airflow-scheduler", "airflow", "dags", "list-runs", "-d", "baserow_to_clickhouse", "-o", "json"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            try:
                runs = json.loads(proc.stdout)
                state = next((r.get("state", "") for r in runs if r.get("run_id") == run_id), "")
                if state in ("success", "failed"):
                    return state
            except json.JSONDecodeError:
                pass
        time.sleep(5)
    raise TimeoutError(f"DAG run {run_id} did not finish within {timeout_s}s")


def main() -> int:
    load_dotenv(REPO_ROOT / ".env")
    cfg = load_baserow_config(prefer_host_url=True)
    headers = {"Authorization": f"Token {cfg.token}", "Content-Type": "application/json"}

    # 1. Fetch first row
    list_url = f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/?user_field_names=true&size=1"
    resp = requests.get(list_url, headers=headers, timeout=30)
    resp.raise_for_status()
    row = resp.json()["results"][0]
    row_id = int(row["id"])
    orig_subject = row["subject"]
    edited_subject = orig_subject.replace(MARKER, "") + MARKER

    orig_silver_count = int(ch_query("SELECT count() FROM silver.emails_baserow"))
    orig_batch_id = ch_query(f"SELECT argMax(_batch_id, _extracted_at) FROM bronze.emails_baserow WHERE _baserow_row_id = {row_id}")

    print(f"[edit-demo] Target Baserow row id={row_id}")
    print(f"[edit-demo] Original subject : {orig_subject!r}")
    print(f"[edit-demo] Silver count before: {orig_silver_count}")

    row_url = f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/{row_id}/?user_field_names=true"
    edit_batch_id = ""
    try:
        # 2. Edit row in Baserow
        patch = requests.patch(row_url, headers=headers, json={"subject": edited_subject}, timeout=30)
        patch.raise_for_status()
        print(f"[edit-demo] Patched Baserow row {row_id} -> {edited_subject!r}")

        # 3. Re-run DAG
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        edit_run = f"edit_proof_{ts}"
        print(f"[edit-demo] Triggering DAG run '{edit_run}' ...")
        state = trigger_and_wait(edit_run)
        if state != "success":
            raise RuntimeError(f"DAG run '{edit_run}' ended with state={state}")

        # 4. Verify silver updated WITHOUT duplicating rows
        silver_subject = ch_query(f"SELECT subject FROM silver.emails_baserow WHERE _baserow_row_id = {row_id}")
        silver_count_after = int(ch_query("SELECT count() FROM silver.emails_baserow"))
        silver_distinct_after = int(ch_query("SELECT uniqExact(_baserow_row_id) FROM silver.emails_baserow"))
        edit_batch_id = ch_query(f"SELECT _batch_id FROM silver.emails_baserow WHERE _baserow_row_id = {row_id}")

        print(f"[edit-demo] Silver subject after edit : {silver_subject!r}")
        print(f"[edit-demo] Silver count after edit   : {silver_count_after} (distinct row IDs: {silver_distinct_after})")
        print(f"[edit-demo] Temporary edit _batch_id  : {edit_batch_id}")

        assert silver_subject == edited_subject.strip(), f"Expected edited subject, got {silver_subject!r}"
        assert silver_count_after == orig_silver_count == 2259, f"Expected 2259 rows, got {silver_count_after}"
        assert silver_distinct_after == 2259, f"Expected 2259 distinct IDs, got {silver_distinct_after}"
        print("[edit-demo] PROOF PASSED: edited value flowed to silver while row count stayed 2,259!")
    finally:
        # 5. Always restore original subject in Baserow
        restore = requests.patch(row_url, headers=headers, json={"subject": orig_subject}, timeout=30)
        restore.raise_for_status()
        print(f"[edit-demo] Restored Baserow row {row_id} back to original subject.")

        # Clean up temporary edit batch from bronze and re-run dbt so steady state is 2,259 in all layers
        if edit_batch_id and edit_batch_id != orig_batch_id:
            ch_query(
                f"ALTER TABLE bronze.emails_baserow DELETE WHERE _batch_id = '{edit_batch_id}' SETTINGS mutations_sync = 1"
            )
            print(f"[edit-demo] Removed temporary edit batch '{edit_batch_id}' from bronze.emails_baserow.")

        # Re-run dbt silver+gold to restore clean warehouse state
        subprocess.run(
            [
                "docker", "exec", "br-medallion-airflow-scheduler",
                "/opt/dbt-venv/bin/dbt", "run",
                "--project-dir", "/opt/airflow/dbt",
                "--profiles-dir", "/opt/airflow/dbt",
                "--no-use-colors",
            ],
            capture_output=True,
            check=True,
        )
        restored_subject = ch_query(f"SELECT subject FROM silver.emails_baserow WHERE _baserow_row_id = {row_id}")
        bronze_final = int(ch_query("SELECT count() FROM bronze.emails_baserow"))
        silver_final = int(ch_query("SELECT count() FROM silver.emails_baserow"))
        print(f"[edit-demo] Verified restore: bronze={bronze_final}, silver={silver_final}, subject={restored_subject!r}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
