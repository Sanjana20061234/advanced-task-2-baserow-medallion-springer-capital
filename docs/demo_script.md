# 5-Minute Screen-Recording Demo Script

**Goal:** Show an end-to-end, reproducible ELT Medallion pipeline using Baserow as a third source, Airflow for orchestration, ClickHouse as the warehouse, and dbt for silver/gold transformations and tests.

---

## 0:00 – 0:45 | Architecture & Repo Tour
- **Show:** VS Code with repo open, focusing on `docs/architecture.md` (Mermaid diagram) and `docker-compose.yaml`.
- **Say:**
  > "For Advanced Task 2, I added Baserow — an open-source no-code database — as a third data source. Everything runs locally in one `docker-compose.yaml` on non-colliding ports: Baserow on 8088, Airflow on 28080, and ClickHouse on 28123 and 29000. It follows strict ELT: raw text lands in ClickHouse bronze first, and all cleaning happens inside ClickHouse with dbt SQL."

## 0:45 – 1:45 | Live Baserow Source
- **Show:** Open `http://localhost:8088` -> workspace **Springer Capital** -> database **customer_care** -> table **emails**.
- **Say:**
  > "Baserow was set up automatically by my idempotent `baserow-seed` script using the REST API — account, workspace, database, table, all 13 raw text columns, all 2,259 rows, and a database token stored only in a gitignored runtime file. Notice raw Python-list strings like `['Cloud management']` and mixed timestamp formats stay untouched here."

## 1:45 – 2:45 | Airflow Orchestration
- **Show:** Open `http://localhost:28080` -> DAGs -> `baserow_to_clickhouse` (Graph view of latest green run) and point out `dbt_baserow_refresh` (paused, `*/10 * * * *`).
- **Say:**
  > "My Airflow DAG runs nine tasks: health check, paginated API extraction, a fail-fast `validate_contract` gate with zero retries, idempotent load into `bronze.emails_baserow`, dbt silver run and tests, dbt gold run and tests, and a row-count report."

## 2:45 – 3:45 | Medallion Proof & Verification
- **Show:** PowerShell terminal running `.\scripts\verify.ps1`.
- **Say:**
  > "Here is the live verification script: bronze, silver, and all six gold tables match, rejected rows are zero, `email_key` has 2,259 unique SHA-256 keys, freshness is computed from the latest bronze ingestion, and every dbt test passes."

## 3:45 – 4:30 | Source-of-Truth Edit Proof
- **Show:** Run `python scripts/demo_edit_row.py`.
- **Say:**
  > "To prove Baserow is truly the source of truth, this script edits one row's subject via the Baserow API, re-runs the DAG, confirms silver reflects the new subject while keeping exactly 2,259 rows via `ReplacingMergeTree`, and then cleanly restores the original row."

## 4:30 – 5:00 | Data Contract Safety & Wrap-Up
- **Show:** Briefly scroll through the summary output of `python scripts/test_negative.py` (or the README table) and `git status` showing no `.env` or runtime tokens.
- **Say:**
  > "My negative tests prove renamed fields, empty tables, invalid API tokens, invalid status values, and bad timestamps all fail before ClickHouse, leaving counts unchanged. No credentials are committed — `.env.example` only has `change_me` placeholders."
