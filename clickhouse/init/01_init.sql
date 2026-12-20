-- ============================================================================
-- ClickHouse initialization DDL for Baserow ELT Medallion stack
-- Runs automatically on first ClickHouse container startup.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS bronze;
CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;

-- Bronze layer: raw, unmodified strings as extracted from Baserow REST API.
-- All cleaning, parsing, canonicalization, and deduplication happen in dbt silver.
CREATE TABLE IF NOT EXISTS bronze.emails_baserow
(
    -- Raw business columns from Baserow (13 columns, all String)
    subject               String,
    sender                String,
    receiver              String,
    timestamp             String,
    message_body          String,
    thread_id             String,
    email_types           String,
    email_status          String,
    email_criticality     String,
    product_types         String,
    agent_effectivity     String,
    agent_efficiency      String,
    customer_satisfaction String,

    -- Ingestion metadata
    _source               LowCardinality(String) DEFAULT 'baserow',
    _baserow_row_id       UInt64,
    _extracted_at         DateTime64(3, 'UTC'),
    _batch_id             String
)
ENGINE = MergeTree()
ORDER BY (_batch_id, _baserow_row_id)
COMMENT 'Raw emails ingested from Baserow REST API by Airflow (ELT landing zone).';
