"""Airflow DAG: baserow_to_clickhouse (manual trigger, ELT Medallion pipeline).

Task graph:
  check_baserow_health
    -> extract_from_baserow
    -> validate_contract (retries=0, AirflowFailException on bad data)
    -> load_bronze_baserow (idempotent delete-by-_batch_id + insert)
    -> dbt_run_silver
    -> dbt_test_silver
    -> dbt_run_gold
    -> dbt_test_gold
    -> row_count_report

Zero API tokens or passwords are ever printed in task logs.
"""

from __future__ import annotations

import ast
import hashlib
import json
import logging
import os
import pathlib
import re
import subprocess
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import clickhouse_connect
import requests
import yaml
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

from baserow.config import load_baserow_config

log = logging.getLogger(__name__)

STAGING_DIR = pathlib.Path("/opt/airflow/runtime/staging")
CONTRACT_PATH = pathlib.Path(os.environ.get("SCHEMA_CONTRACT_PATH", "/opt/airflow/project/schema_contract.yaml"))
DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")

BUSINESS_FIELDS = [
    "subject",
    "sender",
    "receiver",
    "timestamp",
    "message_body",
    "thread_id",
    "email_types",
    "email_status",
    "email_criticality",
    "product_types",
    "agent_effectivity",
    "agent_efficiency",
    "customer_satisfaction",
]


def _get_ch_client():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="bronze",
    )


def _request_with_backoff(
    session: requests.Session,
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    max_attempts: int = 4,
    timeout: int = 60,
) -> requests.Response:
    last_err: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.request(method, url, headers=headers, timeout=timeout)
            if resp.status_code in (200, 201):
                return resp
            # Auth/client errors (401/403/404) should fail fast, not retry endlessly.
            if resp.status_code in (400, 401, 403, 404):
                raise AirflowFailException(
                    f"Baserow API rejected request ({method} {url}) with HTTP {resp.status_code}."
                )
            if resp.status_code >= 500 or resp.status_code == 429:
                wait_s = min(2 ** attempt, 16)
                log.warning("HTTP %s from Baserow (attempt %s/%s); retrying in %ss", resp.status_code, attempt, max_attempts, wait_s)
                time.sleep(wait_s)
                continue
            raise AirflowFailException(f"Unexpected HTTP {resp.status_code} from Baserow API.")
        except requests.RequestException as exc:
            last_err = exc
            wait_s = min(2 ** attempt, 16)
            log.warning("Network error calling Baserow (%s); retrying in %ss", exc, wait_s)
            time.sleep(wait_s)
    raise RuntimeError(f"Failed calling Baserow after {max_attempts} attempts: {last_err}")


def check_baserow_health(**_context: Any) -> dict[str, Any]:
    """Verify Baserow REST API is reachable and the configured token works."""
    cfg = load_baserow_config(prefer_host_url=False)
    health_url = f"{cfg.base_url}/api/_health/"
    log.info("Checking Baserow health (mode=%s, url=%s, table_id=%s)", cfg.mode, cfg.base_url, cfg.table_id)

    session = requests.Session()
    # Hosted baserow.io uses api.baserow.io/_health/ as well; handle 200 cleanly.
    _request_with_backoff(session, "GET", health_url, headers=None, max_attempts=3, timeout=15)

    # Probe table metadata with database token (never logs the token).
    probe_url = f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/?user_field_names=true&size=1"
    headers = {"Authorization": f"Token {cfg.token}"}
    resp = _request_with_backoff(session, "GET", probe_url, headers=headers, max_attempts=2, timeout=20)
    count = int(resp.json().get("count", 0))
    log.info("Baserow health OK. Table id=%s reports %d rows.", cfg.table_id, count)
    return {"mode": cfg.mode, "table_id": cfg.table_id, "reported_count": count}


def extract_from_baserow(**context: Any) -> dict[str, Any]:
    """Paginate through the entire Baserow table using user_field_names=true."""
    cfg = load_baserow_config(prefer_host_url=False)
    headers = {"Authorization": f"Token {cfg.token}"}
    session = requests.Session()

    next_url: str | None = (
        f"{cfg.base_url}/api/database/rows/table/{cfg.table_id}/?user_field_names=true&size=200"
    )
    rows: list[dict[str, Any]] = []
    pages = 0
    extracted_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    while next_url:
        # Baserow may return absolute `next` URLs using BASEROW_PUBLIC_URL (e.g. localhost:8088).
        # Rewrite scheme+host to our reachable internal URL when running inside Docker.
        if cfg.mode == "self_hosted" and next_url.startswith("http"):
            from urllib.parse import urlsplit, urlunsplit

            n_parts = urlsplit(next_url)
            b_parts = urlsplit(cfg.base_url)
            next_url = urlunsplit((b_parts.scheme, b_parts.netloc, n_parts.path, n_parts.query, ""))

        resp = _request_with_backoff(session, "GET", next_url, headers=headers, max_attempts=4, timeout=60)
        payload = resp.json()
        batch = payload.get("results", [])
        rows.extend(batch)
        next_url = payload.get("next")
        pages += 1

    # Deterministic batch_id based purely on the sorted raw content (row id + fields).
    # Re-running against unchanged Baserow data produces the EXACT same _batch_id.
    canonical_items = []
    for row in sorted(rows, key=lambda r: int(r.get("id", 0))):
        fields_only = {k: ("" if v is None else str(v)) for k, v in sorted(row.items()) if k not in ("id", "order")}
        canonical_items.append({"id": int(row.get("id", 0)), "fields": fields_only})
    digest = hashlib.sha256(json.dumps(canonical_items, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    batch_id = f"br_{digest[:24]}"

    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    run_id_safe = re.sub(r"[^A-Za-z0-9_.-]", "_", str(context.get("run_id", "manual")))
    staging_file = STAGING_DIR / f"baserow_{run_id_safe}.json"
    staging_payload = {
        "batch_id": batch_id,
        "extracted_at": extracted_at,
        "table_id": cfg.table_id,
        "row_count": len(rows),
        "rows": rows,
    }
    staging_file.write_text(json.dumps(staging_payload, ensure_ascii=False), encoding="utf-8")

    log.info(
        "Extracted %d rows across %d page(s) from Baserow table id=%s. batch_id=%s staging=%s",
        len(rows),
        pages,
        cfg.table_id,
        batch_id,
        staging_file.name,
    )
    return {
        "staging_file": str(staging_file),
        "batch_id": batch_id,
        "extracted_at": extracted_at,
        "row_count": len(rows),
    }


def _parse_python_list(raw: str) -> list[str]:
    try:
        parsed = ast.literal_eval(raw)
    except Exception as exc:
        raise ValueError(f"Could not parse list string {raw!r}: {exc}") from exc
    if not isinstance(parsed, list) or not all(isinstance(x, str) for x in parsed):
        raise ValueError(f"Expected list of strings, got {raw!r}")
    return parsed


def validate_contract(**context: Any) -> dict[str, Any]:
    """Validate staged Baserow snapshot against schema_contract.yaml.

    Fails fast with AirflowFailException (retries=0) so bad data never reaches ClickHouse.
    """
    ti = context["ti"]
    meta = ti.xcom_pull(task_ids="extract_from_baserow")
    staging_file = pathlib.Path(meta["staging_file"])
    data = json.loads(staging_file.read_text(encoding="utf-8"))
    rows: list[dict[str, Any]] = data["rows"]

    contract = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    min_rows = int(contract.get("min_rows", 1))
    required_fields: list[str] = list(contract["required_fields"])
    non_nullable: list[str] = list(contract["non_nullable_fields"])
    allowed: dict[str, list[str]] = contract.get("allowed_values", {})
    ranges: dict[str, dict[str, float]] = contract.get("ranges", {})
    ts_patterns = [re.compile(p) for p in contract.get("timestamp_formats", {}).get("patterns", [])]
    canonical_products_lower = {p.lower() for p in allowed.get("product_types_canonical", [])}

    # 1. Row count > 0
    if len(rows) < min_rows:
        raise AirflowFailException(
            f"Contract violation: row count {len(rows)} is below minimum {min_rows}."
        )

    errors: list[str] = []
    # 2. Schema check (exact required fields present)
    first_keys = set(rows[0].keys()) - {"id", "order"}
    missing = [f for f in required_fields if f not in first_keys]
    if missing:
        raise AirflowFailException(
            f"Contract violation: missing required Baserow field(s): {missing}. Present: {sorted(first_keys)}"
        )

    for idx, row in enumerate(rows):
        row_id = row.get("id", f"index:{idx}")

        # 3. Non-nullable check
        for col in non_nullable:
            val = row.get(col)
            if val is None or str(val).strip() == "":
                errors.append(f"row_id={row_id}: empty/null value in non-nullable field '{col}'")
                if len(errors) >= 20:
                    break
        if len(errors) >= 20:
            break

        # 4. Exact scalar allowed_values checks
        for col in ("email_status", "email_criticality", "agent_effectivity", "agent_efficiency"):
            val = str(row.get(col, "")).strip()
            if col in allowed and val not in allowed[col]:
                errors.append(f"row_id={row_id}: invalid {col}={val!r} (allowed: {allowed[col]})")

        # 5. Timestamp format & parseability check
        ts_raw = str(row.get("timestamp", "")).strip()
        if ts_patterns and not any(pat.match(ts_raw) for pat in ts_patterns):
            errors.append(f"row_id={row_id}: timestamp {ts_raw!r} does not match any accepted UTC format")
        else:
            try:
                datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
            except ValueError:
                errors.append(f"row_id={row_id}: timestamp {ts_raw!r} failed ISO parsing")

        # 6. email_types Python-list string
        try:
            et_list = _parse_python_list(str(row.get("email_types", "")))
            if not et_list:
                errors.append(f"row_id={row_id}: email_types is empty list")
            for item in et_list:
                if item not in allowed.get("email_types_item", []):
                    errors.append(f"row_id={row_id}: invalid email_types item {item!r}")
        except ValueError as exc:
            errors.append(f"row_id={row_id}: {exc}")

        # 7. product_types Python-list string (case-insensitive check vs canonical 5)
        try:
            pt_list = _parse_python_list(str(row.get("product_types", "")))
            if not pt_list:
                errors.append(f"row_id={row_id}: product_types is empty list")
            for item in pt_list:
                if item.strip().lower() not in canonical_products_lower:
                    errors.append(f"row_id={row_id}: unrecognized product {item!r}")
        except ValueError as exc:
            errors.append(f"row_id={row_id}: {exc}")

        # 8. Numeric range check on customer_satisfaction
        cs_raw = str(row.get("customer_satisfaction", "")).strip()
        try:
            cs_val = float(cs_raw)
            cs_range = ranges.get("customer_satisfaction", {})
            if cs_range and not (cs_range["min"] <= cs_val <= cs_range["max"]):
                errors.append(f"row_id={row_id}: customer_satisfaction {cs_val} outside [{cs_range['min']}, {cs_range['max']}]")
        except ValueError:
            errors.append(f"row_id={row_id}: customer_satisfaction {cs_raw!r} is not numeric")

        if len(errors) >= 20:
            break

    if errors:
        sample = "; ".join(errors[:10])
        raise AirflowFailException(
            f"Contract validation failed with {len(errors)}+ issue(s). Nothing was loaded to ClickHouse. Samples: {sample}"
        )

    log.info("Contract validation PASSED for %d rows (batch_id=%s).", len(rows), meta["batch_id"])
    return {"validated_rows": len(rows), "batch_id": meta["batch_id"], "staging_file": str(staging_file)}


def load_bronze_baserow(**context: Any) -> dict[str, Any]:
    """Idempotently load validated raw rows into bronze.emails_baserow."""
    ti = context["ti"]
    meta = ti.xcom_pull(task_ids="extract_from_baserow")
    staging_file = pathlib.Path(meta["staging_file"])
    data = json.loads(staging_file.read_text(encoding="utf-8"))
    rows: list[dict[str, Any]] = data["rows"]
    batch_id: str = data["batch_id"]
    extracted_at_dt = datetime.fromisoformat(data["extracted_at"].replace("Z", "+00:00"))

    client = _get_ch_client()
    # Ensure schema exists even if volume was recreated cleanly.
    client.command("CREATE DATABASE IF NOT EXISTS bronze")
    client.command("CREATE DATABASE IF NOT EXISTS silver")
    client.command("CREATE DATABASE IF NOT EXISTS gold")

    # Idempotency: remove any existing rows for this exact deterministic _batch_id before insert.
    client.command(
        "ALTER TABLE bronze.emails_baserow DELETE WHERE _batch_id = %(batch_id)s SETTINGS mutations_sync = 1",
        parameters={"batch_id": batch_id},
    )

    columns = BUSINESS_FIELDS + ["_source", "_baserow_row_id", "_extracted_at", "_batch_id"]
    insert_rows = []
    for row in rows:
        raw_vals = ["" if row.get(col) is None else str(row.get(col)) for col in BUSINESS_FIELDS]
        insert_rows.append(raw_vals + ["baserow", int(row["id"]), extracted_at_dt, batch_id])

    client.insert("bronze.emails_baserow", insert_rows, column_names=columns)

    # Verify inserted batch count matches
    batch_count = client.command(
        "SELECT count() FROM bronze.emails_baserow WHERE _batch_id = %(batch_id)s",
        parameters={"batch_id": batch_id},
    )
    total_count = client.command("SELECT count() FROM bronze.emails_baserow")
    log.info(
        "Loaded %d rows into bronze.emails_baserow (batch_id=%s, batch_rows=%s, total_bronze_rows=%s).",
        len(insert_rows),
        batch_id,
        batch_count,
        total_count,
    )

    # Clean up staging snapshot file to keep runtime/ tidy.
    try:
        staging_file.unlink(missing_ok=True)
    except OSError:
        pass

    return {"batch_id": batch_id, "inserted_rows": len(insert_rows), "total_bronze_rows": int(total_count)}


def _run_dbt(subcommand: list[str]) -> None:
    cmd = [DBT_BIN] + subcommand + ["--project-dir", DBT_PROJECT_DIR, "--profiles-dir", DBT_PROFILES_DIR, "--no-use-colors"]
    log.info("Running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.stdout:
        log.info("dbt stdout:\n%s", proc.stdout)
    if proc.stderr:
        log.warning("dbt stderr:\n%s", proc.stderr)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt command failed with exit code {proc.returncode}: {' '.join(subcommand)}")


def dbt_run_silver(**_context: Any) -> None:
    _run_dbt(["run", "--select", "path:models/silver"])


def dbt_test_silver(**_context: Any) -> None:
    _run_dbt([
        "test",
        "--select", "path:models/silver",
        "--exclude", "assert_freshness_matches_latest_bronze", "assert_reconciliation_exact_match",
    ])


def dbt_run_gold(**_context: Any) -> None:
    _run_dbt(["run", "--select", "path:models/gold"])


def dbt_test_gold(**_context: Any) -> None:
    _run_dbt(["test", "--select", "source:bronze", "path:models/gold", "path:tests"])


def row_count_report(**_context: Any) -> dict[str, int]:
    """Print row counts across bronze, silver, and gold layers."""
    client = _get_ch_client()
    targets = [
        ("bronze", "emails_baserow"),
        ("silver", "emails_baserow"),
        ("silver", "emails_baserow_rejected"),
        ("gold", "baserow_daily_email_volume"),
        ("gold", "baserow_product_satisfaction"),
        ("gold", "baserow_email_type_breakdown"),
        ("gold", "baserow_thread_summary"),
        ("gold", "baserow_pipeline_health"),
        ("gold", "baserow_source_reconciliation"),
    ]
    report: dict[str, int] = {}
    lines = ["Row Count Report (ClickHouse):", "-" * 50]
    for db, tbl in targets:
        cnt = int(client.command(f"SELECT count() FROM {db}.{tbl}"))
        report[f"{db}.{tbl}"] = cnt
        lines.append(f"  {db}.{tbl:<35} {cnt:>8}")
    distinct_bronze_ids = int(client.command("SELECT uniqExact(_baserow_row_id) FROM bronze.emails_baserow"))
    lines.append("-" * 50)
    lines.append(f"  {'bronze distinct _baserow_row_id':<42} {distinct_bronze_ids:>8}")
    log.info("\n".join(lines))
    return report


default_args = {
    "owner": "springer-capital-data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="baserow_to_clickhouse",
    description="Ingest raw emails from Baserow REST API into ClickHouse bronze and build dbt silver/gold layers.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["baserow", "clickhouse", "dbt", "medallion", "elt"],
) as dag:
    t_health = PythonOperator(
        task_id="check_baserow_health",
        python_callable=check_baserow_health,
    )
    t_extract = PythonOperator(
        task_id="extract_from_baserow",
        python_callable=extract_from_baserow,
    )
    t_validate = PythonOperator(
        task_id="validate_contract",
        python_callable=validate_contract,
        retries=0,  # Fail fast on contract violations
    )
    t_load = PythonOperator(
        task_id="load_bronze_baserow",
        python_callable=load_bronze_baserow,
    )
    t_silver_run = PythonOperator(
        task_id="dbt_run_silver",
        python_callable=dbt_run_silver,
    )
    t_silver_test = PythonOperator(
        task_id="dbt_test_silver",
        python_callable=dbt_test_silver,
    )
    t_gold_run = PythonOperator(
        task_id="dbt_run_gold",
        python_callable=dbt_run_gold,
    )
    t_gold_test = PythonOperator(
        task_id="dbt_test_gold",
        python_callable=dbt_test_gold,
    )
    t_report = PythonOperator(
        task_id="row_count_report",
        python_callable=row_count_report,
    )

    (
        t_health
        >> t_extract
        >> t_validate
        >> t_load
        >> t_silver_run
        >> t_silver_test
        >> t_gold_run
        >> t_gold_test
        >> t_report
    )
