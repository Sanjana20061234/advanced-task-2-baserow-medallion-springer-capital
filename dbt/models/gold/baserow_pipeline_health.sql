{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='source_name'
    )
}}

-- Gold observability: Pipeline health and freshness semantics.
-- Freshness lag is explicitly computed from the LATEST bronze ingestion (max(_extracted_at)),
-- never from the first-seen row (min(_extracted_at)).

WITH bronze_stats AS (
    SELECT
        count() AS bronze_total_rows,
        uniqExact(_baserow_row_id) AS bronze_distinct_row_ids,
        uniqExact(_batch_id) AS bronze_batch_count,
        max(_extracted_at) AS latest_bronze_extracted_at,
        min(_extracted_at) AS first_bronze_extracted_at
    FROM {{ source('bronze', 'emails_baserow') }}
),
silver_stats AS (
    SELECT
        count() AS silver_row_count,
        uniqExact(email_key) AS silver_distinct_email_keys,
        max(_extracted_at) AS latest_silver_extracted_at,
        min(email_timestamp_utc) AS earliest_email_utc,
        max(email_timestamp_utc) AS latest_email_utc
    FROM {{ ref('emails_baserow') }}
),
rejected_stats AS (
    SELECT count() AS rejected_row_count
    FROM {{ ref('emails_baserow_rejected') }}
)

SELECT
    'baserow' AS source_name,
    b.bronze_total_rows,
    b.bronze_distinct_row_ids,
    b.bronze_batch_count,
    s.silver_row_count,
    s.silver_distinct_email_keys,
    r.rejected_row_count,
    b.latest_bronze_extracted_at,
    b.first_bronze_extracted_at,
    s.latest_silver_extracted_at,
    now64(3, 'UTC') AS health_checked_at_utc,
    round(
        (toUnixTimestamp64Milli(now64(3, 'UTC')) - toUnixTimestamp64Milli(b.latest_bronze_extracted_at)) / 1000.0,
        2
    ) AS freshness_lag_seconds,
    round(
        (toUnixTimestamp64Milli(now64(3, 'UTC')) - toUnixTimestamp64Milli(b.latest_bronze_extracted_at)) / 60000.0,
        2
    ) AS freshness_lag_minutes,
    s.earliest_email_utc,
    s.latest_email_utc
FROM bronze_stats AS b
CROSS JOIN silver_stats AS s
CROSS JOIN rejected_stats AS r
