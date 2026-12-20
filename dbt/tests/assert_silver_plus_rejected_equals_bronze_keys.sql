-- Custom test: silver + rejected row counts MUST equal distinct bronze _baserow_row_id keys.
-- Returns rows (fails) if any key is dropped or duplicated.

WITH counts AS (
    SELECT
        (SELECT uniqExact(_baserow_row_id) FROM {{ source('bronze', 'emails_baserow') }}) AS bronze_distinct_keys,
        (SELECT count() FROM {{ ref('emails_baserow') }}) AS silver_rows,
        (SELECT count() FROM {{ ref('emails_baserow_rejected') }}) AS rejected_rows
)
SELECT *
FROM counts
WHERE silver_rows + rejected_rows != bronze_distinct_keys
