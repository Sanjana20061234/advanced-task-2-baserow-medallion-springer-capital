"""Shared Baserow connection resolver for Airflow DAGs and host scripts.

Supports two modes:
  1. self_hosted (default): reads connection details written by baserow-seed
     to runtime/baserow_connection.json.
  2. hosted: reads BASEROW_URL, BASEROW_API_TOKEN, and BASEROW_TABLE_ID from env.

Never prints or logs API token values.
"""

from __future__ import annotations

import json
import os
import pathlib
from dataclasses import dataclass


def _is_unset(value: str | None) -> bool:
    if value is None:
        return True
    cleaned = value.strip()
    return cleaned == "" or cleaned.lower() == "change_me"


@dataclass(frozen=True)
class BaserowConfig:
    base_url: str
    token: str
    table_id: int
    database_id: int | None
    workspace_id: int | None
    table_name: str
    mode: str


def load_baserow_config(prefer_host_url: bool = False) -> BaserowConfig:
    """Resolve Baserow API URL, database token, and target table ID.

    Args:
        prefer_host_url: True when running from Windows/host scripts (uses
            http://localhost:<BASEROW_PORT> instead of internal Docker DNS).
    """
    mode = os.environ.get("BASEROW_MODE", "self_hosted").strip().lower()
    env_url = os.environ.get("BASEROW_URL", "").strip()
    env_token = os.environ.get("BASEROW_API_TOKEN", "").strip()
    env_table_id = os.environ.get("BASEROW_TABLE_ID", "").strip()

    # Hosted mode or explicit env override
    if mode == "hosted" or (not _is_unset(env_token) and not _is_unset(env_table_id)):
        if _is_unset(env_token) or _is_unset(env_table_id):
            raise RuntimeError(
                "BASEROW_MODE=hosted requires BASEROW_API_TOKEN and BASEROW_TABLE_ID to be set."
            )
        base_url = env_url.rstrip("/") if not _is_unset(env_url) else "https://api.baserow.io"
        return BaserowConfig(
            base_url=base_url,
            token=env_token,
            table_id=int(env_table_id),
            database_id=None,
            workspace_id=None,
            table_name=os.environ.get("BASEROW_TABLE_NAME", "emails"),
            mode="hosted",
        )

    # Self-hosted mode: load runtime file written by baserow-seed
    default_runtime = pathlib.Path(__file__).resolve().parent.parent / "runtime" / "baserow_connection.json"
    runtime_path = pathlib.Path(os.environ.get("BASEROW_RUNTIME_CONFIG", str(default_runtime)))
    if not runtime_path.exists():
        raise RuntimeError(
            f"Baserow runtime config not found at {runtime_path}. "
            "Run `docker compose up -d baserow-seed` (or set BASEROW_API_TOKEN + BASEROW_TABLE_ID)."
        )

    data = json.loads(runtime_path.read_text(encoding="utf-8"))
    if prefer_host_url:
        port = os.environ.get("BASEROW_PORT", "8088")
        base_url = os.environ.get("BASEROW_PUBLIC_URL", f"http://localhost:{port}").rstrip("/")
    else:
        base_url = os.environ.get("BASEROW_INTERNAL_URL", data.get("internal_url", "http://baserow:80")).rstrip("/")

    token = data.get("token", "")
    if _is_unset(token):
        raise RuntimeError(f"Missing or placeholder token in {runtime_path}")

    return BaserowConfig(
        base_url=base_url,
        token=token,
        table_id=int(data["table_id"]),
        database_id=int(data["database_id"]) if data.get("database_id") is not None else None,
        workspace_id=int(data["workspace_id"]) if data.get("workspace_id") is not None else None,
        table_name=data.get("table_name", "emails"),
        mode="self_hosted",
    )
