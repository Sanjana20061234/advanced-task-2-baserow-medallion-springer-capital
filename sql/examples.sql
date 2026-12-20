-- ============================================================================
-- Example ClickHouse SQL queries across bronze, silver, and gold layers
-- Run inside the container without typing the password:
--   docker exec -it br-medallion-clickhouse bash -lc \
--     'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
-- ============================================================================

-- 1. Bronze: inspect raw unmodified strings (note Python-list strings & mixed timestamps)
SELECT
    _baserow_row_id,
    _source,
    _batch_id,
    _extracted_at,
    timestamp,
    email_types,
    product_types,
    leftUTF8(message_body, 80) AS body_preview
FROM bronze.emails_baserow
ORDER BY _baserow_row_id
LIMIT 5;

-- 2. Silver: confirm all 5 cleaning fixes worked
SELECT
    _baserow_row_id,
    email_key,
    email_timestamp_utc,
    email_types,
    product_types,
    email_status,
    email_criticality,
    customer_satisfaction
FROM silver.emails_baserow
ORDER BY _baserow_row_id
LIMIT 5;

-- 3. Silver: verify mojibake curly apostrophe repair (originally 3 rows had 'â€™')
SELECT
    b._baserow_row_id,
    substring(b.message_body, greatest(1, position(b.message_body, 'â') - 8), 32) AS bronze_raw,
    substring(s.message_body, greatest(1, position(b.message_body, 'â') - 8), 30) AS silver_fixed
FROM bronze.emails_baserow AS b
INNER JOIN silver.emails_baserow AS s USING (_baserow_row_id)
WHERE position(b.message_body, 'â€™') > 0
ORDER BY b._baserow_row_id;

-- 4. Gold: product satisfaction leaderboard
SELECT *
FROM gold.baserow_product_satisfaction
ORDER BY email_mentions DESC;

-- 5. Gold: email type and status breakdown
SELECT *
FROM gold.baserow_email_type_breakdown
ORDER BY email_count DESC;

-- 6. Gold: top 10 longest email threads by message count
SELECT
    thread_id,
    email_count,
    duration_hours,
    latest_status,
    avg_customer_satisfaction,
    products_mentioned
FROM gold.baserow_thread_summary
ORDER BY email_count DESC, duration_hours DESC
LIMIT 10;

-- 7. Gold: pipeline health & latest-ingestion freshness
SELECT *
FROM gold.baserow_pipeline_health;

-- 8. Gold: reconciliation check against expected 2,259 rows
SELECT *
FROM gold.baserow_source_reconciliation;
