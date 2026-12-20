-- Custom test: pipeline health freshness must reflect the LATEST bronze ingestion
-- (max(_extracted_at)), never an earlier first-seen batch.

WITH actual AS (
    SELECT max(_extracted_at) AS max_ts
    FROM {{ source('bronze', 'emails_baserow') }}
)
SELECT
    h.latest_bronze_extracted_at,
    a.max_ts
FROM {{ ref('baserow_pipeline_health') }} AS h
CROSS JOIN actual AS a
WHERE h.latest_bronze_extracted_at != a.max_ts
