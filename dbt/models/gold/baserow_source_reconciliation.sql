{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='source_name'
    )
}}

-- Gold reconciliation: Compares Baserow bronze distinct rows, silver rows,
-- distinct email_keys, rejected rows, and expected dataset count (2,259).

WITH bronze_agg AS (
    SELECT
        count() AS bronze_total_rows,
        uniqExact(_baserow_row_id) AS bronze_distinct_row_ids
    FROM {{ source('bronze', 'emails_baserow') }}
),
silver_agg AS (
    SELECT
        count() AS silver_rows,
        uniqExact(_baserow_row_id) AS silver_distinct_row_ids,
        uniqExact(email_key) AS silver_distinct_email_keys
    FROM {{ ref('emails_baserow') }}
),
rejected_agg AS (
    SELECT count() AS rejected_rows
    FROM {{ ref('emails_baserow_rejected') }}
)

SELECT
    'baserow' AS source_name,
    toUInt64(2259) AS expected_rows,
    b.bronze_total_rows,
    b.bronze_distinct_row_ids,
    s.silver_rows,
    s.silver_distinct_row_ids,
    s.silver_distinct_email_keys,
    r.rejected_rows,
    (s.silver_rows + r.rejected_rows) AS accounted_rows,
    toInt64(s.silver_rows) - toInt64(2259) AS diff_vs_expected,
    (
        s.silver_rows = 2259
        AND s.silver_distinct_email_keys = 2259
        AND (s.silver_rows + r.rejected_rows) = b.bronze_distinct_row_ids
        AND r.rejected_rows = 0
    ) AS is_reconciled,
    now64(3, 'UTC') AS reconciled_at_utc
FROM bronze_agg AS b
CROSS JOIN silver_agg AS s
CROSS JOIN rejected_agg AS r
