# advanced-task-2-baserow-medallion-springer-capital

End-to-end **ELT Medallion pipeline** adding **Baserow** (an open-source no-code relational database) as a third data source alongside previous tasks (DHAP-34, DHAP-42, Advanced Task 1).

Data lands raw from the Baserow REST API into **ClickHouse** (`bronze`), and all cleaning, parsing, canonicalization, deduplication, and analytics happen inside ClickHouse via **dbt SQL** (`silver` and `gold`), orchestrated by **Apache Airflow 2.10.5** in a single `docker-compose.yaml`.

---

## 1. Architecture Overview

```mermaid
flowchart LR
    CSV["data/customer_care_emails.csv<br/>(2,259 rows x 13 cols)"]
    SEED["baserow-seed<br/>(one-shot idempotent REST seeder)"]
    BR["Baserow 2.4.3<br/>DB: customer_care / Table: emails<br/>(Host Port 8088)"]
    HOSTED["Hosted baserow.io<br/>(optional: BASEROW_MODE=hosted)"]

    subgraph AF["Apache Airflow 2.10.5 (LocalExecutor, Host Port 28080)"]
        direction TB
        T1["check_baserow_health"]
        T2["extract_from_baserow<br/>(token auth, pagination)"]
        T3["validate_contract<br/>(retries=0, schema_contract.yaml)"]
        T4["load_bronze_baserow<br/>(delete by _batch_id + insert)"]
        T5["dbt_run_silver / dbt_test_silver"]
        T6["dbt_run_gold / dbt_test_gold"]
        T7["row_count_report"]
        T1 --> T2 --> T3 --> T4 --> T5 --> T6 --> T7
    end

    PG["PostgreSQL 16.15<br/>(Airflow metadata, internal)"]

    subgraph CH["ClickHouse 25.8 LTS (HTTP 28123 / Native 29000)"]
        direction TB
        B["bronze.emails_baserow<br/>MergeTree (raw String + metadata)"]
        S["silver.emails_baserow<br/>ReplacingMergeTree(_extracted_at)<br/>+ emails_baserow_rejected"]
        G["gold.* (6 tables)<br/>daily_email_volume | product_satisfaction<br/>email_type_breakdown | thread_summary<br/>pipeline_health | source_reconciliation"]
        B --> S --> G
    end

    CSV --> SEED --> BR
    BR --> T1
    BR --> T2
    HOSTED -. "optional alternative" .-> T1
    PG --- AF
    T4 --> B
    T5 --> S
    T6 --> G
```

See also [docs/architecture.md](docs/architecture.md) and [docs/demo_script.md](docs/demo_script.md).

---

## 2. Why ELT? What is Baserow?

### Why ELT (not ETL)?
- Every column in Baserow is stored as raw `text` / `long_text` with **zero type conversion**.
- Airflow extracts the exact raw strings and lands them unmodified in `bronze.emails_baserow` alongside lineage metadata (`_source`, `_baserow_row_id`, `_extracted_at`, `_batch_id`).
- All transformations (timestamp parsing, Python-list parsing, product canonicalization, mojibake repair, SHA-256 keying, deduplication) run **inside ClickHouse** as version-controlled, testable **dbt SQL**.
- Benefits: full raw audit trail, reproducible re-transforms when rules change, and fast vectorized SQL execution inside ClickHouse.

### Why Baserow works well as a third source
**Baserow** is an open-source Airtable-style no-code relational database with a built-in REST API, database tokens, pagination, and batch endpoints. Business or ops teams can view and edit rows directly in a spreadsheet-like UI, while Airflow pulls updates cleanly via REST API and ClickHouse `ReplacingMergeTree` updates silver rows without duplicates.

---

## 3. Prerequisites & RAM Needs

- **Windows 11** with **Docker Desktop** (WSL 2 backend) and **PowerShell 5.1+** (or Linux/macOS/Git Bash with Bash + `make`).
- **Docker RAM allocation:** **6 GB minimum** recommended (Baserow all-in-one ~2.5 GB, ClickHouse ~1.2 GB, Airflow webserver + scheduler ~2 GB, Postgres ~0.4 GB).
- **Python 3.11+** on the host (for `scripts/generate_env.py`, `scripts/demo_edit_row.py`, `scripts/test_negative.py`, and unit tests).

---

## 4. Port Table & Container Names

All containers use the prefix `br-medallion-`, and host ports intentionally avoid the earlier stack's ports (`8080`, `18080`, `8123`, `19000`, `8443`, `8081`, `9000`, `9001`):

| Service | Container Name | Image (Pinned) | Host Port | Container Port |
|---|---|---|---|---|
| Baserow (Web UI & REST API) | `br-medallion-baserow` | `baserow/baserow:2.4.3` | **8088** | 80 |
| Baserow Seeder (one-shot) | `br-medallion-baserow-seed` | `br-medallion-airflow:2.10.5-dbt` | — | — |
| Apache Airflow Webserver | `br-medallion-airflow-webserver` | `br-medallion-airflow:2.10.5-dbt` (base `apache/airflow:2.10.5-python3.11`) | **28080** | 8080 |
| Apache Airflow Scheduler | `br-medallion-airflow-scheduler` | `br-medallion-airflow:2.10.5-dbt` | — | 8974 |
| ClickHouse HTTP | `br-medallion-clickhouse` | `clickhouse/clickhouse-server:25.8` | **28123** | 8123 |
| ClickHouse Native TCP | `br-medallion-clickhouse` | `clickhouse/clickhouse-server:25.8` | **29000** | 9000 |
| PostgreSQL (Airflow metadata) | `br-medallion-postgres` | `postgres:16.15-alpine` | internal only | 5432 |

Python packages pinned in `Dockerfile.airflow`:
- Airflow env: `clickhouse-connect==1.14.0`, `requests==2.34.2`, `pandas==2.2.3`, `pyyaml==6.0.3`
- Isolated `/opt/dbt-venv`: `dbt-core==1.11.17`, `dbt-clickhouse==1.10.4`

---

## 5. Setup & How to Run

### One-command demo

**Windows PowerShell:**
```powershell
.\scripts\demo.ps1
```

**Bash / Make:**
```bash
make demo
# or:
bash scripts/demo.sh
```

### Step-by-step (manual control)

**PowerShell:**
```powershell
# 1. Generate .env with strong random passwords (gitignored; secrets are never printed)
python scripts/generate_env.py

# 2. Build and start the entire stack (first boot takes ~2-4 min)
docker compose up -d --build

# 3. Check container health & confirm baserow-seed exited 0
docker ps -a --filter "name=br-medallion"
docker logs br-medallion-baserow-seed

# 4. Unpause and trigger the Airflow DAG
docker exec br-medallion-airflow-scheduler airflow dags unpause baserow_to_clickhouse
docker exec br-medallion-airflow-scheduler airflow dags trigger baserow_to_clickhouse

# 5. Verify counts, reconciliation, freshness, and all 73 dbt tests
.\scripts\verify.ps1
```

**Bash:**
```bash
make env
make up
make trigger
make verify
```

### Alternative: Hosted `baserow.io` mode
Self-hosted is the default (`BASEROW_MODE=self_hosted`). To point Airflow at a hosted `baserow.io` database instead, set these in `.env`:
```env
BASEROW_MODE=hosted
BASEROW_URL=https://api.baserow.io
BASEROW_API_TOKEN=<your-baserow-database-token>
BASEROW_TABLE_ID=<numeric-table-id>
```
`baserow-seed` skips seeding automatically in hosted mode, and Airflow extracts directly from `BASEROW_URL`.

### Alternative: Manual Baserow Web UI setup
1. Open `http://localhost:8088` and sign up / sign in.
2. Create workspace **Springer Capital**.
3. Inside the workspace, create a **Database** named `customer_care`.
4. Create/rename a table to `emails` with one **Single line text** field per CSV column (use **Long text** for `message_body`).
5. Import `data/customer_care_emails.csv` via table menu → **Import file** (confirm **2,259** rows).
6. Go to **Settings → Database tokens → Create token**, grant CRUD access to the workspace, copy the token and table ID (from the browser URL) into `.env` (`BASEROW_API_TOKEN`, `BASEROW_TABLE_ID`).

---

## 6. How to Open & Inspect Each Layer

| UI | URL | Credentials |
|---|---|---|
| **Baserow** | http://localhost:8088 | `BASEROW_ADMIN_EMAIL` / `BASEROW_ADMIN_PASSWORD` in `.env` |
| **Airflow** | http://localhost:28080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` in `.env` |
| **ClickHouse HTTP** | http://localhost:28123/ping | `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` in `.env` |

### Inspect ClickHouse (password read from container env, never typed in CLI)

**PowerShell:**
```powershell
docker exec -it br-medallion-clickhouse bash -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
```

**Run example queries from [sql/examples.sql](sql/examples.sql):**
```powershell
Get-Content sql/examples.sql -Raw | docker exec -i br-medallion-clickhouse bash -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
```

Useful queries inside `clickhouse-client`:
```sql
-- Bronze (raw strings + metadata)
SELECT _baserow_row_id, timestamp, email_types, product_types FROM bronze.emails_baserow LIMIT 5;

-- Silver (typed UTC, Array(String), canonical products, unique email_key)
SELECT _baserow_row_id, email_key, email_timestamp_utc, email_types, product_types FROM silver.emails_baserow LIMIT 5;

-- Gold (reconciliation & health)
SELECT * FROM gold.baserow_source_reconciliation;
SELECT * FROM gold.baserow_pipeline_health;
```

---

## 7. Airflow DAGs

1. **`baserow_to_clickhouse`** (schedule: `None`, manual trigger):
   `check_baserow_health` → `extract_from_baserow` → `validate_contract` (`retries=0`, `AirflowFailException`) → `load_bronze_baserow` (deterministic `_batch_id`, delete-by-batch_id + insert) → `dbt_run_silver` → `dbt_test_silver` → `dbt_run_gold` → `dbt_test_gold` → `row_count_report`.
2. **`dbt_baserow_refresh`** (schedule: `*/10 * * * *`, **paused by default**):
   `dbt_run_silver` → `dbt_test_silver` → `dbt_run_gold` → `dbt_test_gold`.

---

## 8. Data Issues Found (Real CSV Inspection)

Dataset: `data/customer_care_emails.csv` (2,259 rows, 13 columns, 1,505,981 bytes, SHA-256 `5d56efd79e36d59699679abf55e85aa6ebcb75c870dc9b4920690c470d9eb963`, date range `2023-08-12` to `2023-12-20` UTC):

1. **Repeating `thread_id`**: 671 distinct threads across 2,259 emails — not a primary key. Fixed by building `email_key = SHA-256(thread_id|utc_iso_ms_Z|sender|md5(cleaned_body))` → **2,259 unique keys**.
2. **Six timestamp formats**: `YYYY-MM-DD HH:MM:SS+00:00` (1,055), `YYYY-MM-DDTHH:MM:SSZ` (1,007), `YYYY-MM-DDTHH:MM:SS.fffZ` (105), `YYYY-MM-DD HH:MM:SS.ffffff+00:00` (53), `YYYY-MM-DD HH:MM:SS` (35), `YYYY-MM-DDTHH:MM:SS.ffffff` (4). All parsed to `DateTime64(3, 'UTC')`.
3. **Python-list strings**: `email_types` (`inquiry`, `issue`, `suggestion`, `other matter`) and `product_types` (1–4 items per email) stored like `"['Cloud management', 'API development']"`. Parsed to ClickHouse `Array(String)`.
4. **Product casing drift**: 10 raw variants mapping to 5 canonical names (`API Development`, `API Monitoring`, `Cloud Management`, `IAM Service`, `Mercury Language`).
5. **Mojibake**: 3 `message_body` rows contain `â€™` instead of `'` (e.g., `Hereâ€™s`, `Itâ€™s`, `canâ€™t`). Repaired in ClickHouse SQL; 0 remain in silver.
6. **Sender casing**: 90 distinct `sender` strings vs 89 lowercased (`John.Doe@example.com` vs `john.doe@example.com`). Exposed as `sender_lower` while keeping raw `sender` intact for `email_key` stability.
7. **Leading/trailing whitespace**: 2 `subject` values and 20 `message_body` values trimmed in silver.
8. **`customer_satisfaction` range**: spans `[-0.9954, 0.9991]` (i.e. `[-1, 1]`, not `[0, 1]`). Reflected in `schema_contract.yaml` and silver validation.

---

## 9. Results I Checked (Real Output)

Every output below was captured from actually running this stack locally on Docker Desktop (Windows 11) on `2026-12-20`.

### Baserow seed & idempotency (`docker compose run --rm baserow-seed`)
```text
[baserow-seed] Reusing workspace 'Springer Capital' (id=7).
[baserow-seed] Reusing database 'customer_care' (id=9).
[baserow-seed] Reusing table 'emails' (id=36).
[baserow-seed] Reusing database token 'airflow-medallion-token' (id=1).
[baserow-seed] Deleted 2 blank starter row(s) from table id=36.
[baserow-seed] Loaded 500/2259 rows into Baserow table id=36...
[baserow-seed] Loaded 1000/2259 rows into Baserow table id=36...
[baserow-seed] Loaded 1500/2259 rows into Baserow table id=36...
[baserow-seed] Loaded 2000/2259 rows into Baserow table id=36...
[baserow-seed] Loaded 2259/2259 rows into Baserow table id=36...
[baserow-seed] Verified 2259 rows in Baserow.

--- Idempotency re-run ---
[baserow-seed] Table already has 2259 rows (matches CSV). Skipping insert (idempotent).
[baserow-seed] Baserow seed complete.
```

### Idempotency proof (two consecutive Airflow DAG runs)
```text
e2e_run_clean_1 finished: success (all 9 tasks success)
Counts after run 1: {'bronze.emails_baserow': 2259, 'silver.emails_baserow': 2259, 'silver.emails_baserow_rejected': 0, 'gold.baserow_daily_email_volume': 24, 'gold.baserow_product_satisfaction': 5, 'gold.baserow_email_type_breakdown': 7, 'gold.baserow_thread_summary': 671, 'gold.baserow_pipeline_health': 1, 'gold.baserow_source_reconciliation': 1}

e2e_run_clean_2 finished: success (all 9 tasks success)
Counts after run 2: {'bronze.emails_baserow': 2259, 'silver.emails_baserow': 2259, 'silver.emails_baserow_rejected': 0, 'gold.baserow_daily_email_volume': 24, 'gold.baserow_product_satisfaction': 5, 'gold.baserow_email_type_breakdown': 7, 'gold.baserow_thread_summary': 671, 'gold.baserow_pipeline_health': 1, 'gold.baserow_source_reconciliation': 1}

IDEMPOTENCY CHECK: PASS (all counts identical!)
```

### Full verification (`.\scripts\verify.ps1`)
```text
============================================================
 Baserow ELT Medallion Verification
============================================================

[1/4] ClickHouse Row Counts
  bronze.emails_baserow                      2259
  silver.emails_baserow                      2259
  silver.emails_baserow_rejected                0
  gold.baserow_daily_email_volume              24
  gold.baserow_product_satisfaction             5
  gold.baserow_email_type_breakdown             7
  gold.baserow_thread_summary                 671
  gold.baserow_pipeline_health                  1
  gold.baserow_source_reconciliation            1
  bronze distinct _baserow_row_id            2259
  silver distinct email_key                  2259

[2/4] Reconciliation Check (gold.baserow_source_reconciliation)
┌─source_name─┬─expected_rows─┬─bronze_total_rows─┬─bronze_distinct_row_ids─┬─silver_rows─┬─silver_distinct_email_keys─┬─rejected_rows─┬─is_reconciled─┐
1. │ baserow     │          2259 │              2259 │                    2259 │        2259 │                       2259 │             0 │             1 │
   └─────────────┴───────────────┴───────────────────┴─────────────────────────┴─────────────┴────────────────────────────┴───────────────┴───────────────┘

[3/4] Pipeline Health & Freshness (latest bronze ingestion)
┌─source_name─┬─bronze_total_rows─┬─silver_row_count─┬─rejected_row_count─┬─latest_bronze_extracted_at─┬─freshness_lag_seconds─┐
1. │ baserow     │              2259 │             2259 │                  0 │    2026-12-20 17:12:36.870 │                 60.87 │
   └─────────────┴───────────────────┴──────────────────┴────────────────────┴────────────────────────────┴───────────────────────┘

[4/4] Running dbt test suite
Finished running 73 data tests in 0 hours 0 minutes and 9.34 seconds (9.34s).
Completed successfully
Done. PASS=73 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=73

ALL VERIFICATION CHECKS PASSED.
```

### Gold analytical samples
```text
   ┌─product_name─────┬─email_mentions─┬─distinct_threads─┬─avg_customer_satisfaction─┬─completion_rate_pct─┐
1. │ Cloud Management │            790 │              237 │                    0.0242 │               63.16 │
2. │ IAM Service      │            789 │              233 │                    0.0232 │                62.1 │
3. │ API Development  │            694 │              212 │                    0.0091 │                56.2 │
4. │ Mercury Language │            663 │              204 │                    0.0293 │               56.11 │
5. │ API Monitoring   │            626 │              201 │                    0.0435 │               57.19 │
   └──────────────────┴────────────────┴──────────────────┴───────────────────────────┴─────────────────────┘

   ┌─email_type───┬─email_status─┬─email_count─┬─distinct_threads─┬─avg_customer_satisfaction─┐
1. │ issue        │ completed    │         883 │              203 │                     0.017 │
2. │ issue        │ ongoing      │         561 │              194 │                    0.0021 │
3. │ inquiry      │ completed    │         354 │               93 │                    0.1096 │
4. │ inquiry      │ ongoing      │         254 │               96 │                    0.0934 │
5. │ suggestion   │ ongoing      │         113 │               54 │                   -0.0211 │
6. │ suggestion   │ completed    │          92 │               40 │                    0.1329 │
7. │ other matter │ ongoing      │           2 │                1 │                    0.6722 │
   └──────────────┴──────────────┴─────────────┴──────────────────┴───────────────────────────┘
```

### Edit-in-Baserow proof (`python scripts/demo_edit_row.py`)
```text
[edit-demo] Target Baserow row id=3
[edit-demo] Original subject : 'Mercury Language Documentation Issue'
[edit-demo] Silver count before: 2259
[edit-demo] Patched Baserow row 3 -> 'Mercury Language Documentation Issue [BASEROW_EDIT_PROOF]'
[edit-demo] Triggering DAG run 'edit_proof_20261220T183355' ...
[edit-demo] Silver subject after edit : 'Mercury Language Documentation Issue [BASEROW_EDIT_PROOF]'
[edit-demo] Silver count after edit   : 2259 (distinct row IDs: 2259)
[edit-demo] Temporary edit _batch_id  : br_d7fd2cd79daf801a274e366b
[edit-demo] PROOF PASSED: edited value flowed to silver while row count stayed 2,259!
[edit-demo] Restored Baserow row 3 back to original subject.
[edit-demo] Removed temporary edit batch 'br_d7fd2cd79daf801a274e366b' from bronze.emails_baserow.
[edit-demo] Verified restore: bronze=2259, silver=2259, subject='Mercury Language Documentation Issue'
```

### Negative tests (`python scripts/test_negative.py`)
```text
========================================================================
 NEGATIVE TEST SUMMARY
========================================================================
  (a) renamed/missing field    PASS   validate_contract=failed       load_bronze=upstream_failed
  (b) empty table              PASS   validate_contract=failed       load_bronze=upstream_failed
  (c) invalid API token        PASS   check_health=failed            load_bronze=upstream_failed
  (d) invalid email_status     PASS   validate_contract=failed       load_bronze=upstream_failed
  (e) invalid timestamp        PASS   validate_contract=failed       load_bronze=upstream_failed
========================================================================
All ClickHouse counts verified identical to baseline after every test.
```

### Local unit tests (`python -m unittest discover -s tests -v`)
```text
Ran 6 tests in 0.539s
OK
```

---

## 10. Design Decisions & Trade-offs

- **Deterministic `_batch_id` vs full table truncate**: Hashing the sorted snapshot makes unchanged re-runs idempotent while preserving an audit trail when rows change in Baserow.
- **`ReplacingMergeTree(_extracted_at)` + `row_number()` + `OPTIMIZE TABLE ... FINAL`**: Guarantees immediate, exact deduplication right after every run rather than waiting for background ClickHouse merges. Trade-off: slight write overhead, negligible at 2,259 rows.
- **Baserow blank starter rows**: Baserow's default table creation inserts 2 empty rows. `seed_baserow.py` passes `"data": []` on creation and safely clears empty starter rows if present.
- **Separate `/opt/dbt-venv`**: Avoids `dbt-core` / `click` / `jinja2` dependency conflicts inside Airflow 2.10.5.
- **File staging instead of Airflow XCom**: Raw JSON snapshots land in gitignored `runtime/staging/` and are deleted after bronze insert, preventing PostgreSQL metadata bloat.
- **Stdin SQL piping in `verify.ps1`**: Avoids Windows PowerShell 5.1 nested double-quote stripping when invoking `clickhouse-client` inside Docker.

---

## 11. Troubleshooting

| Issue | Fix |
|---|---|
| **Port already in use** | Check ports `8088`, `28080`, `28123`, `29000` (`netstat -ano \| findstr :8088`). Override `BASEROW_PORT`, `AIRFLOW_PORT`, etc. in `.env`. |
| **Baserow slow to start** | First boot runs Django migrations inside the all-in-one container (~90–150 s). Watch with `docker logs -f br-medallion-baserow`. |
| **401 / invalid Baserow token** | Re-run `docker compose run --rm baserow-seed` to refresh `runtime/baserow_connection.json` (self-hosted), or check `BASEROW_API_TOKEN` in `.env` (hosted). |
| **dbt cannot connect to ClickHouse** | Confirm `br-medallion-clickhouse` is healthy (`docker ps`), and that `CLICKHOUSE_PASSWORD` in `.env` matches what ClickHouse initialized with (if changed, run `make reset` and start fresh). |
| **Docker runs out of memory** | Increase Docker Desktop → Settings → Resources → Memory to **6 GB+** (Baserow + Airflow + ClickHouse need ~4–5 GB steady state). |
| **Baserow `ALLOWED_HOSTS` error from Airflow** | `BASEROW_EXTRA_PUBLIC_URLS` in `docker-compose.yaml` already whitelists `http://baserow:80` and `http://br-medallion-baserow:80`. Do not remove it. |
| **Garbled box characters in PowerShell** | `scripts/verify.ps1` sets UTF-8 (`chcp 65001` and `[Console]::OutputEncoding`) automatically. |

---

## 12. Stopping & Resetting

```powershell
# Stop containers (keeps all Baserow, ClickHouse, and Airflow data volumes)
docker compose down

# FULL reset (deletes all volumes and local runtime/ token config)
docker compose down -v
Remove-Item -Recurse -Force runtime -ErrorAction SilentlyContinue
```

*(Keep `.env` if you want the same passwords on next start, or run `python scripts/generate_env.py --force` to regenerate.)*

---

## 13. Dataset Credit & Licence

- **Dataset:** [`rtweera/customer_care_emails`](https://huggingface.co/datasets/rtweera/customer_care_emails) on Hugging Face (2,259 rows, 13 columns)
- **Licence:** **GPL-3.0**
- Reused from prior coursework tasks: DHAP-34, DHAP-42, and Advanced Task 1.
