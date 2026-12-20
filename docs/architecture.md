# Architecture — Baserow ELT Medallion Pipeline

## System Overview

This project adds **Baserow** (an open-source no-code relational database) as a third source feeding a ClickHouse Medallion warehouse orchestrated by Apache Airflow and transformed with dbt SQL.

```mermaid
flowchart LR
    CSV["data/customer_care_emails.csv<br/>(2,259 rows x 13 cols)"]
    SEED["baserow-seed<br/>(one-shot idempotent REST seeder)"]
    BR["Baserow 2.4.3<br/>DB: customer_care / Table: emails<br/>(Port 8088)"]
    HOSTED["Hosted baserow.io<br/>(optional via BASEROW_MODE=hosted)"]

    subgraph AF["Apache Airflow 2.10.5 (LocalExecutor, Port 28080)"]
        direction TB
        T1["check_baserow_health"]
        T2["extract_from_baserow<br/>(REST API + pagination)"]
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
        G["gold.* (6 marts & health)<br/>daily_volume | product_satisfaction<br/>email_type_breakdown | thread_summary<br/>pipeline_health | source_reconciliation"]
        B --> S --> G
    end

    CSV --> SEED --> BR
    BR --> T1
    BR --> T2
    HOSTED -. "alternative mode" .-> T1
    PG --- AF
    T4 --> B
    T5 --> S
    T6 --> G
```

## Key Design Choices

| Choice | Rationale |
|---|---|
| **ELT (not ETL)** | Baserow stores all columns as `text` / `long_text`. Airflow lands exact raw strings in `bronze.emails_baserow`. All parsing, mojibake repair, product canonicalization, and deduplication run inside ClickHouse via version-controlled dbt SQL. |
| **Deterministic `_batch_id`** | SHA-256 of sorted `{id, fields}` from Baserow. Re-running against unchanged data deletes and replaces the exact same `_batch_id`, keeping bronze strictly idempotent. |
| **`ReplacingMergeTree(_extracted_at)` on `_baserow_row_id`** | When a row is edited in Baserow and re-ingested, silver keeps the latest version per `_baserow_row_id` (plus `row_number()` deduplication and `OPTIMIZE TABLE ... FINAL` post-hook), so row counts stay at 2,259. |
| **Fail-fast contract gate** | `validate_contract` runs with `retries=0` and raises `AirflowFailException` on schema drift, empty tables, invalid domains, or unparseable timestamps — nothing reaches ClickHouse. |
| **Isolated `/opt/dbt-venv`** | Prevents `dbt-core` / `dbt-clickhouse` dependency conflicts with Airflow 2.10.5's Python environment. |
| **Non-colliding ports** | Baserow `8088`, Airflow `28080`, ClickHouse HTTP `28123`, native `29000` — zero overlap with prior task stacks. |
| **Freshness semantics** | Computed from `max(_extracted_at)` in `bronze.emails_baserow` (latest ingestion), never from first-seen rows. |
| **Quarantine table** | `silver.emails_baserow_rejected` captures any row failing silver quality checks with `reject_reason`, so `silver + rejected == distinct bronze row IDs`. |
