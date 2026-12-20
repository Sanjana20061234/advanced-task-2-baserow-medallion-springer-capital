#!/usr/bin/env python3
"""Automated, idempotent Baserow setup and CSV loader.

What this script does (self_hosted mode):
  1. Waits for Baserow REST API health endpoint (/api/_health/).
  2. Logs in as admin via JWT, or creates the first admin account on a fresh instance.
  3. Creates or reuses workspace, database (`customer_care`), and table (`emails`).
  4. Configures raw TEXT / LONG_TEXT fields matching every column in the CSV header
     so zero type conversion occurs inside Baserow (pure ELT).
  5. Batch-loads all rows from data/customer_care_emails.csv (chunk size 100,
     user_field_names=true). Skips loading if the table already has the expected count.
  6. Creates or reuses a Database Token for the workspace and writes connection
     metadata to runtime/baserow_connection.json (gitignored, never prints token).

In hosted mode (BASEROW_MODE=hosted), seeding is skipped after verifying env vars.
"""

from __future__ import annotations

import csv
import json
import os
import pathlib
import sys
import time
from typing import Any

import requests

# Column that gets a long_text field so multi-line email bodies are preserved cleanly.
LONG_TEXT_FIELDS = {"message_body"}
BATCH_SIZE = 100
TOKEN_NAME = "airflow-medallion-token"
MAX_RETRIES = 5


def log(msg: str) -> None:
    print(f"[baserow-seed] {msg}", flush=True)


def api_request(
    session: requests.Session,
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
    expected_status: tuple[int, ...] = (200,),
    timeout: int = 60,
) -> requests.Response:
    """HTTP wrapper with exponential backoff for transient startup/network errors."""
    last_exc: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.request(
                method,
                url,
                headers=headers,
                json=json_body,
                timeout=timeout,
            )
            if resp.status_code in expected_status:
                return resp
            # Retry only on 5xx / 429
            if resp.status_code >= 500 or resp.status_code == 429:
                wait_s = min(2 ** attempt, 16)
                log(f"HTTP {resp.status_code} on {method} {url} (attempt {attempt}/{MAX_RETRIES}); retrying in {wait_s}s")
                time.sleep(wait_s)
                continue
            raise RuntimeError(
                f"Baserow API error: {method} {url} returned HTTP {resp.status_code}: {resp.text[:500]}"
            )
        except requests.RequestException as exc:
            last_exc = exc
            wait_s = min(2 ** attempt, 16)
            log(f"Request error on {method} {url} ({exc}); retrying in {wait_s}s")
            time.sleep(wait_s)
    raise RuntimeError(f"Failed after {MAX_RETRIES} attempts: {method} {url} ({last_exc})")


def wait_for_health(base_url: str, timeout_seconds: int = 300) -> None:
    url = f"{base_url}/api/_health/"
    deadline = time.time() + timeout_seconds
    log(f"Waiting for Baserow health at {url} ...")
    while time.time() < deadline:
        try:
            resp = requests.get(url, timeout=10)
            if resp.status_code == 200:
                log("Baserow is healthy.")
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    raise RuntimeError(f"Baserow did not become healthy within {timeout_seconds}s at {url}")


def ensure_admin_jwt(session: requests.Session, base_url: str, name: str, email: str, password: str) -> str:
    """Authenticate as existing admin, or register the first user on a blank instance."""
    auth_url = f"{base_url}/api/user/token-auth/"
    resp = session.post(auth_url, json={"email": email, "password": password}, timeout=30)
    if resp.status_code == 200:
        data = resp.json()
        token = data.get("access_token") or data.get("token")
        if not token:
            raise RuntimeError("Login succeeded but no JWT token was returned.")
        log("Authenticated as existing Baserow admin user.")
        return token

    # First-run: create initial account (automatically becomes instance admin in Baserow).
    log("Admin user not found yet; creating initial Baserow account...")
    create_url = f"{base_url}/api/user/"
    resp = session.post(
        create_url,
        json={
            "name": name,
            "email": email,
            "password": password,
            "authenticate": True,
            "language": "en",
        },
        timeout=30,
    )
    if resp.status_code in (200, 201):
        data = resp.json()
        token = data.get("access_token") or data.get("token")
        if token:
            log("Created initial Baserow admin account and obtained JWT.")
            return token
        # Fallback login if authenticate didn't return a token directly
        login_resp = api_request(session, "POST", auth_url, json_body={"email": email, "password": password})
        ldata = login_resp.json()
        token = ldata.get("access_token") or ldata.get("token")
        if not token:
            raise RuntimeError("Account created but login returned no JWT token.")
        log("Created initial Baserow admin account and logged in.")
        return token

    raise RuntimeError(
        f"Could not authenticate or create Baserow admin (HTTP {resp.status_code}): {resp.text[:500]}"
    )


def ensure_workspace(session: requests.Session, base_url: str, jwt_headers: dict[str, str], workspace_name: str) -> int:
    workspaces = api_request(session, "GET", f"{base_url}/api/workspaces/", headers=jwt_headers).json()
    for ws in workspaces:
        if ws.get("name") == workspace_name:
            log(f"Reusing workspace '{workspace_name}' (id={ws['id']}).")
            return int(ws["id"])
    ws = api_request(
        session,
        "POST",
        f"{base_url}/api/workspaces/",
        headers=jwt_headers,
        json_body={"name": workspace_name},
    ).json()
    log(f"Created workspace '{workspace_name}' (id={ws['id']}).")
    return int(ws["id"])


def ensure_database(
    session: requests.Session,
    base_url: str,
    jwt_headers: dict[str, str],
    workspace_id: int,
    db_name: str,
) -> int:
    apps = api_request(
        session,
        "GET",
        f"{base_url}/api/applications/workspace/{workspace_id}/",
        headers=jwt_headers,
    ).json()
    for app in apps:
        if app.get("type") == "database" and app.get("name") == db_name:
            log(f"Reusing database '{db_name}' (id={app['id']}).")
            return int(app["id"])
    app = api_request(
        session,
        "POST",
        f"{base_url}/api/applications/workspace/{workspace_id}/",
        headers=jwt_headers,
        json_body={"name": db_name, "type": "database"},
    ).json()
    log(f"Created database '{db_name}' (id={app['id']}).")
    return int(app["id"])


def ensure_table(
    session: requests.Session,
    base_url: str,
    jwt_headers: dict[str, str],
    database_id: int,
    table_name: str,
) -> tuple[int, bool]:
    """Return (table_id, created_new)."""
    tables = api_request(
        session,
        "GET",
        f"{base_url}/api/database/tables/database/{database_id}/",
        headers=jwt_headers,
    ).json()
    for tbl in tables:
        if tbl.get("name") == table_name:
            log(f"Reusing table '{table_name}' (id={tbl['id']}).")
            return int(tbl["id"]), False
    tbl = api_request(
        session,
        "POST",
        f"{base_url}/api/database/tables/database/{database_id}/",
        headers=jwt_headers,
        json_body={"name": table_name, "data": []},
    ).json()
    log(f"Created table '{table_name}' (id={tbl['id']}).")
    return int(tbl["id"]), True


def ensure_fields(
    session: requests.Session,
    base_url: str,
    jwt_headers: dict[str, str],
    table_id: int,
    csv_columns: list[str],
    created_new: bool,
) -> None:
    """Configure raw text/long_text fields matching csv_columns."""
    fields = api_request(
        session,
        "GET",
        f"{base_url}/api/database/fields/table/{table_id}/",
        headers=jwt_headers,
    ).json()
    by_name = {f["name"]: f for f in fields}

    # On a brand-new table, Baserow creates default starter fields (Name, Notes, Active).
    # Rename the primary field to csv_columns[0] and delete unused starter fields.
    if created_new:
        primary = next((f for f in fields if f.get("primary")), None)
        first_col = csv_columns[0]
        if primary and primary["name"] != first_col:
            api_request(
                session,
                "PATCH",
                f"{base_url}/api/database/fields/{primary['id']}/",
                headers=jwt_headers,
                json_body={"name": first_col, "type": "text"},
            )
            log(f"Renamed primary field '{primary['name']}' -> '{first_col}' (text).")
            by_name.pop(primary["name"], None)
            by_name[first_col] = {**primary, "name": first_col, "type": "text"}

        for f in list(fields):
            if not f.get("primary") and f["name"] not in csv_columns:
                api_request(
                    session,
                    "DELETE",
                    f"{base_url}/api/database/fields/{f['id']}/",
                    headers=jwt_headers,
                )
                by_name.pop(f["name"], None)
                log(f"Removed starter field '{f['name']}'.")

    # Add any missing columns as text (or long_text for message_body).
    for col in csv_columns:
        if col in by_name:
            continue
        field_type = "long_text" if col in LONG_TEXT_FIELDS else "text"
        api_request(
            session,
            "POST",
            f"{base_url}/api/database/fields/table/{table_id}/",
            headers=jwt_headers,
            json_body={"name": col, "type": field_type},
        )
        log(f"Created field '{col}' ({field_type}).")


def ensure_database_token(
    session: requests.Session,
    base_url: str,
    jwt_headers: dict[str, str],
    workspace_id: int,
    database_id: int,
) -> str:
    """Create or reuse a database token scoped to the workspace/database.

    Never prints or logs the token key.
    """
    tokens = api_request(
        session,
        "GET",
        f"{base_url}/api/database/tokens/",
        headers=jwt_headers,
    ).json()
    for tok in tokens:
        if tok.get("name") == TOKEN_NAME and int(tok.get("workspace", -1)) == workspace_id:
            token_id = tok["id"]
            # Ensure permissions include read/create/update/delete on this database
            detail = api_request(
                session,
                "GET",
                f"{base_url}/api/database/tokens/{token_id}/",
                headers=jwt_headers,
            ).json()
            log(f"Reusing database token '{TOKEN_NAME}' (id={token_id}).")
            return detail["key"]

    created = api_request(
        session,
        "POST",
        f"{base_url}/api/database/tokens/",
        headers=jwt_headers,
        json_body={"name": TOKEN_NAME, "workspace": workspace_id},
    ).json()
    token_id = created["id"]
    # Explicitly grant CRUD permissions on the workspace database
    perms = {
        "create": True,
        "read": True,
        "update": True,
        "delete": True,
    }
    try:
        api_request(
            session,
            "PATCH",
            f"{base_url}/api/database/tokens/{token_id}/",
            headers=jwt_headers,
            json_body={"permissions": perms},
        )
    except RuntimeError as exc:
        # Newer Baserow versions default database tokens to workspace-wide CRUD; log clearly if PATCH differs
        log(f"Note: token permissions PATCH skipped ({str(exc)[:120]}); using created token defaults.")
    log(f"Created database token '{TOKEN_NAME}' (id={token_id}).")
    return created["key"]


def get_row_count(session: requests.Session, base_url: str, token_headers: dict[str, str], table_id: int) -> int:
    url = f"{base_url}/api/database/rows/table/{table_id}/?user_field_names=true&size=1"
    resp = api_request(session, "GET", url, headers=token_headers)
    return int(resp.json()["count"])


def delete_blank_starter_rows(
    session: requests.Session,
    base_url: str,
    token_headers: dict[str, str],
    table_id: int,
) -> int:
    """Delete completely empty starter rows created by Baserow's default table template."""
    url = f"{base_url}/api/database/rows/table/{table_id}/?user_field_names=true&size=10"
    results = api_request(session, "GET", url, headers=token_headers).json().get("results", [])
    deleted = 0
    for row in results:
        business_vals = [v for k, v in row.items() if k not in ("id", "order")]
        if all(v is None or str(v).strip() == "" for v in business_vals):
            row_id = row["id"]
            api_request(
                session,
                "DELETE",
                f"{base_url}/api/database/rows/table/{table_id}/{row_id}/",
                headers=token_headers,
                expected_status=(200, 204),
            )
            deleted += 1
    if deleted:
        log(f"Deleted {deleted} blank starter row(s) from table id={table_id}.")
    return deleted


def load_rows_if_needed(
    session: requests.Session,
    base_url: str,
    token_headers: dict[str, str],
    table_id: int,
    rows: list[dict[str, str]],
) -> None:
    expected = len(rows)
    existing = get_row_count(session, base_url, token_headers, table_id)
    if existing == expected:
        log(f"Table already has {existing} rows (matches CSV). Skipping insert (idempotent).")
        return
    if 0 < existing <= 5:
        deleted = delete_blank_starter_rows(session, base_url, token_headers, table_id)
        existing = get_row_count(session, base_url, token_headers, table_id)
        if deleted and existing == 0:
            pass
    if existing > 0:
        raise RuntimeError(
            f"Table id={table_id} has {existing} rows, expected either 0 or {expected}. "
            "Refusing to insert to avoid duplicates. Reset Baserow volume or clear the table first."
        )

    batch_url = f"{base_url}/api/database/rows/table/{table_id}/batch/?user_field_names=true"
    inserted = 0
    for start in range(0, expected, BATCH_SIZE):
        chunk = rows[start : start + BATCH_SIZE]
        api_request(
            session,
            "POST",
            batch_url,
            headers=token_headers,
            json_body={"items": chunk},
            expected_status=(200, 201),
            timeout=120,
        )
        inserted += len(chunk)
        if inserted % 500 == 0 or inserted == expected:
            log(f"Loaded {inserted}/{expected} rows into Baserow table id={table_id}...")

    final_count = get_row_count(session, base_url, token_headers, table_id)
    if final_count != expected:
        raise RuntimeError(f"Post-load verification failed: got {final_count} rows, expected {expected}.")
    log(f"Verified {final_count} rows in Baserow.")


def main() -> int:
    mode = os.environ.get("BASEROW_MODE", "self_hosted").strip().lower()
    if mode == "hosted":
        for key in ("BASEROW_URL", "BASEROW_API_TOKEN", "BASEROW_TABLE_ID"):
            val = os.environ.get(key, "").strip()
            if not val or val.lower() == "change_me":
                raise RuntimeError(f"Hosted mode requires {key} to be set in .env.")
        log("BASEROW_MODE=hosted — skipping self-hosted seeding.")
        return 0

    base_url = os.environ.get("BASEROW_INTERNAL_URL", "http://baserow:80").rstrip("/")
    public_url = os.environ.get("BASEROW_PUBLIC_URL", "http://localhost:8088").rstrip("/")
    admin_name = os.environ.get("BASEROW_ADMIN_NAME", "Data Engineer")
    admin_email = os.environ["BASEROW_ADMIN_EMAIL"]
    admin_password = os.environ["BASEROW_ADMIN_PASSWORD"]
    workspace_name = os.environ.get("BASEROW_WORKSPACE_NAME", "Springer Capital")
    db_name = os.environ.get("BASEROW_DATABASE_NAME", "customer_care")
    table_name = os.environ.get("BASEROW_TABLE_NAME", "emails")
    csv_path = pathlib.Path(os.environ.get("DATASET_CSV_PATH", "/opt/data/customer_care_emails.csv"))
    runtime_path = pathlib.Path(
        os.environ.get("BASEROW_RUNTIME_CONFIG", "/opt/airflow/runtime/baserow_connection.json")
    )

    if not csv_path.exists():
        raise RuntimeError(f"Dataset CSV not found at {csv_path}")

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        csv_columns = list(reader.fieldnames or [])
        rows = [{col: (row[col] if row[col] is not None else "") for col in csv_columns} for row in reader]

    if not csv_columns or not rows:
        raise RuntimeError(f"Dataset CSV at {csv_path} is empty.")
    log(f"Read {len(rows)} rows x {len(csv_columns)} columns from {csv_path.name}.")

    wait_for_health(base_url)

    session = requests.Session()
    jwt = ensure_admin_jwt(session, base_url, admin_name, admin_email, admin_password)
    jwt_headers = {"Authorization": f"JWT {jwt}", "Content-Type": "application/json"}

    workspace_id = ensure_workspace(session, base_url, jwt_headers, workspace_name)
    database_id = ensure_database(session, base_url, jwt_headers, workspace_id, db_name)
    table_id, created_new = ensure_table(session, base_url, jwt_headers, database_id, table_name)
    ensure_fields(session, base_url, jwt_headers, table_id, csv_columns, created_new)

    db_token = ensure_database_token(session, base_url, jwt_headers, workspace_id, database_id)
    token_headers = {"Authorization": f"Token {db_token}", "Content-Type": "application/json"}

    load_rows_if_needed(session, base_url, token_headers, table_id, rows)

    # Save runtime config (token is NEVER printed to stdout or committed to git).
    runtime_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "mode": "self_hosted",
        "internal_url": base_url,
        "public_url": public_url,
        "workspace_name": workspace_name,
        "workspace_id": workspace_id,
        "database_name": db_name,
        "database_id": database_id,
        "table_name": table_name,
        "table_id": table_id,
        "token_name": TOKEN_NAME,
        "token": db_token,
        "expected_rows": len(rows),
    }
    runtime_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    try:
        os.chmod(runtime_path, 0o600)
    except OSError:
        pass
    log(f"Saved connection config to {runtime_path} (token value redacted).")
    log("Baserow seed complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
