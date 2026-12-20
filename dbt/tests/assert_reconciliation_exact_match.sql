-- Custom test: reconciliation table must confirm exact match to 2,259 rows and keys.

SELECT *
FROM {{ ref('baserow_source_reconciliation') }}
WHERE is_reconciled != 1
   OR silver_rows != 2259
   OR silver_distinct_email_keys != 2259
   OR rejected_rows != 0
