#!/usr/bin/env python3
"""Negative tests proving bad Baserow inputs are blocked BEFORE ClickHouse bronze.

Scenarios tested against the REAL Baserow API and Airflow DAG `baserow_to_clickhouse`:
  (a) Renamed/missing field in the Baserow table   -> blocked at validate_contract
  (b) Empty Baserow table (0 rows)                 -> blocked at validate_contract
  (c) Invalid API token                            -> blocked at check_baserow_health (HTTP 401)
  (d) Invalid email_status value                   -> blocked at validate_contract
  (e) Invalid timestamp format                     -> blocked at validate_contract

After every test:
  - Asserts `load_bronze_baserow` did NOT succeed (`upstream_failed` or `None`).
  - Asserts ALL ClickHouse layer counts are completely unchanged.
  - Restores Baserow and runtime config in a `finally` block.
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

RUNTIME_PATH = REPO_ROOT / "runtime" / "baserow_connection.json"


def load_dotenv(env_path: pathlib.Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def ch_counts() -> dict[str, int]:
    tables = [
        "bronze.emails_baserow",
        "silver.emails_baserow",
        "silver.emails_baserow_rejected",
        "gold.baserow_daily_email_volume",
        "gold.baserow_product_satisfaction",
        "gold.baserow_email_type_breakdown",
        "gold.baserow_thread_summary",
        "gold.baserow_pipeline_health",
        "gold.baserow_source_reconciliation",
    ]
    out: dict[str, int] = {}
    for t in tables:
        cmd = [
            "docker", "exec", "-i", "br-medallion-clickhouse",
            "bash", "-lc",
            'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"',
        ]
        proc = subprocess.run(cmd, input=f"SELECT count() FROM {t}\n", capture_output=True, text=True, check=True)
        out[t] = int(proc.stdout.strip())
    return out


def get_admin_jwt(base_url: str) -> str:
    email = os.environ["BASEROW_ADMIN_EMAIL"]
    password = os.environ["BASEROW_ADMIN_PASSWORD"]
    resp = requests.post(f"{base_url}/api/user/token-auth/", json={"email": email, "password": password}, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return data.get("access_token") or data["token"]


def run_dag_expect_failure(label: str, expected_failed_tasks: set[str], timeout_s: int = 240) -> tuple[str, dict[str, str]]:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    run_id = f"neg_{label}_{ts}"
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
    dag_state = ""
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
                    dag_state = state
                    break
            except json.JSONDecodeError:
                pass
        time.sleep(4)

    if dag_state != "failed":
        raise AssertionError(f"[{label}] Expected DAG run '{run_id}' to FAIL, got '{dag_state}'")

    # Inspect per-task states
    task_states: dict[str, str] = {}
    tproc = subprocess.run(
        ["docker", "exec", "br-medallion-airflow-scheduler", "airflow", "tasks", "states-for-dag-run", "baserow_to_clickhouse", run_id],
        capture_output=True,
        text=True,
        check=True,
    )
    for line in tproc.stdout.splitlines():
        parts = [p.strip() for p in line.split("|")]
        if len(parts) >= 4 and parts[2] not in ("task_id", ""):
            task_states[parts[2]] = parts[3]

    failed_tasks = {t for t, s in task_states.items() if s == "failed"}
    if not (failed_tasks & expected_failed_tasks):
        raise AssertionError(
            f"[{label}] Expected one of {sorted(expected_failed_tasks)} to fail, got task states: {task_states}"
        )
    if task_states.get("load_bronze_baserow") == "success":
        raise AssertionError(f"[{label}] load_bronze_baserow MUST NOT succeed on negative test!")

    return run_id, task_states


def main() -> int:
    load_dotenv(REPO_ROOT / ".env")
    cfg = load_baserow_config(prefer_host_url=True)
    if cfg.mode != "self_hosted":
        print("Skipping mutating negative tests in hosted mode.")
        return 0

    tok_headers = {"Authorization": f"Token {cfg.token}", "Content-Type": "application/json"}
    jwt = get_admin_jwt(cfg.base_url)
    jwt_headers = {"Authorization": f"JWT {jwt}", "Content-Type": "application/json"}

    baseline_counts = ch_counts()
    print("[neg] Baseline ClickHouse counts:", baseline_counts)
    orig_runtime_text = RUNTIME_PATH.read_text(encoding="utf-8")

    results: list[tuple[str, str, str, str]] = []

    # ------------------------------------------------------------------
    # Test (a): Renamed / missing field
    # ------------------------------------------------------------------
    fields = requests.get(f"{cfg.base_url}/api/database/fields/table/{cfg.table_id}/", headers=jwt_headers, timeout=30).json()
    target_field = next(f for f in fields if f["name"] == "agent_efficiency")
    try:
        print("\n[neg-a] Temporarily renaming field 'agent_efficiency' -> 'agent_efficiency_renamed' ...")
        requests.patch(
            f"{cfg.base_url}/api/database/fields/{target_field['id']}/",
            headers=jwt_headers,
            json={"name": "agent_efficiency_renamed"},
            timeout=30,
        ).raise_for_status()
        run_id, tstates = run_dag_expect_failure("renamed_field", {"validate_contract"})
        after = ch_counts()
        assert after == baseline_counts, f"Counts changed! {after} != {baseline_counts}"
        results.append(("(a) renamed/missing field", "PASS", f"validate_contract={tstates.get('validate_contract')}", f"load_bronze={tstates.get('load_bronze_baserow')}"))
        print(f"[neg-a] PASS (run={run_id}): blocked at validate_contract; counts unchanged.")
    finally:
        requests.patch(
            f"{cfg.base_url}/api/database/fields/{target_field['id']}/",
            headers=jwt_headers,
            json={"name": "agent_efficiency"},
            timeout=30,
        ).raise_for_status()
        print("[neg-a] Restored field name to 'agent_efficiency'.")

    # ------------------------------------------------------------------
    # Test (b): Empty table (temporary table with 0 rows)
    # ------------------------------------------------------------------
    empty_table_id: int | None = None
    try:
        print("\n[neg-b] Creating temporary empty table 'emails_empty_negtest' ...")
        tbl = requests.post(
            f"{cfg.base_url}/api/database/tables/database/{cfg.database_id}/",
            headers=jwt_headers,
            json={"name": "emails_empty_negtest"},
            timeout=30,
        )
        tbl.raise_for_status()
        empty_table_id = int(tbl.json()["id"])

        data = json.loads(orig_runtime_text)
        data["table_id"] = empty_table_id
        RUNTIME_PATH.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")

        run_id, tstates = run_dag_expect_failure("empty_table", {"validate_contract"})
        after = ch_counts()
        assert after == baseline_counts, f"Counts changed! {after} != {baseline_counts}"
        results.append(("(b) empty table", "PASS", f"validate_contract={tstates.get('validate_contract')}", f"load_bronze={tstates.get('load_bronze_baserow')}"))
        print(f"[neg-b] PASS (run={run_id}): blocked at validate_contract; counts unchanged.")
    finally:
        RUNTIME_PATH.write_text(orig_runtime_text, encoding="utf-8")
        if empty_table_id is not None:
            requests.delete(f"{cfg.base_url}/api/database/tables/{empty_table_id}/", headers=jwt_headers, timeout=30)
            print(f"[neg-b] Deleted temporary table id={empty_table_id} and restored runtime config.")

    # ------------------------------------------------------------------
    # Test (c): Invalid API token
    # ------------------------------------------------------------------
    try:
        print("\n[neg-c] Temporarily setting invalid API token in runtime config ...")
        data = json.loads(orig_runtime_text)
        data["token"] = "invalid_token_for_negative_test_0000"
        RUNTIME_PATH.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")

        run_id, tstates = run_dag_expect_failure("invalid_token", {"check_baserow_health", "extract_from_baserow"})
        after = ch_counts()
        assert after == baseline_counts, f"Counts changed! {after} != {baseline_counts}"
        results.append(("(c) invalid API token", "PASS", f"check_health={tstates.get('check_baserow_health')}", f"load_bronze={tstates.get('load_bronze_baserow')}"))
        print(f"[neg-c] PASS (run={run_id}): blocked at check_baserow_health; counts unchanged.")
    finally:
        RUNTIME_PATH.write_text(orig_runtime_text, encoding="utf-8")
        print("[neg-c] Restored valid runtime config.")

    # ------------------------------------------------------------------
    # Test (d): Row with invalid email_status
    # ------------------------------------------------------------------
    first_row = requests.get(
        f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/?user_field_names=true&size=1",
        headers=tok_headers,
        timeout=30,
    ).json()["results"][0]
    row_id = int(first_row["id"])
    orig_status = first_row["email_status"]
    orig_ts = first_row["timestamp"]
    row_url = f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/{row_id}/?user_field_names=true"

    try:
        print(f"\n[neg-d] Temporarily setting row {row_id} email_status='bogus_status' ...")
        requests.patch(row_url, headers=tok_headers, json={"email_status": "bogus_status"}, timeout=30).raise_for_status()
        run_id, tstates = run_dag_expect_failure("invalid_status", {"validate_contract"})
        after = ch_counts()
        assert after == baseline_counts, f"Counts changed! {after} != {baseline_counts}"
        results.append(("(d) invalid email_status", "PASS", f"validate_contract={tstates.get('validate_contract')}", f"load_bronze={tstates.get('load_bronze_baserow')}"))
        print(f"[neg-d] PASS (run={run_id}): blocked at validate_contract; counts unchanged.")
    finally:
        requests.patch(row_url, headers=tok_headers, json={"email_status": orig_status}, timeout=30).raise_for_status()
        print(f"[neg-d] Restored row {row_id} email_status={orig_status!r}.")

    # ------------------------------------------------------------------
    # Test (e): Row with invalid timestamp
    # ------------------------------------------------------------------
    try:
        print(f"\n[neg-e] Temporarily setting row {row_id} timestamp='not-a-timestamp' ...")
        requests.patch(row_url, headers=tok_headers, json={"timestamp": "not-a-timestamp"}, timeout=30).raise_for_status()
        run_id, tstates = run_dag_expect_failure("invalid_timestamp", {"validate_contract"})
        after = ch_counts()
        assert after == baseline_counts, f"Counts changed! {after} != {baseline_counts}"
        results.append(("(e) invalid timestamp", "PASS", f"validate_contract={tstates.get('validate_contract')}", f"load_bronze={tstates.get('load_bronze_baserow')}"))
        print(f"[neg-e] PASS (run={run_id}): blocked at validate_contract; counts unchanged.")
    finally:
        requests.patch(row_url, headers=tok_headers, json={"timestamp": orig_ts}, timeout=30).raise_for_status()
        print(f"[neg-e] Restored row {row_id} timestamp={orig_ts!r}.")

    print("\n" + "=" * 72)
    print(" NEGATIVE TEST SUMMARY")
    print("=" * 72)
    for name, status, gate, downstream in results:
        print(f"  {name:<28} {status:<6} {gate:<30} {downstream}")
    print("=" * 72)
    print("All ClickHouse counts verified identical to baseline after every test.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
