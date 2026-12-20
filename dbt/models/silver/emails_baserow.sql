{{
    config(
        materialized='table',
        schema='silver',
        engine='ReplacingMergeTree(_extracted_at)',
        order_by='_baserow_row_id',
        post_hook='OPTIMIZE TABLE {{ this }} FINAL'
    )
}}

-- Silver layer: cleaned, typed, canonicalized, and deduplicated customer care emails
-- sourced from Baserow. Uses ReplacingMergeTree(_extracted_at) on _baserow_row_id so
-- editing a row in Baserow updates that row instead of creating a duplicate.

WITH latest_bronze AS (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY _baserow_row_id
            ORDER BY _extracted_at DESC, _batch_id DESC
        ) AS _rn
    FROM {{ source('bronze', 'emails_baserow') }}
),

parsed AS (
    SELECT
        _baserow_row_id,
        _source,
        _extracted_at,
        _batch_id,

        -- Trim whitespace & repair UTF-8/Windows-1252 mojibake
        {{ fix_mojibake('subject') }} AS subject,
        trim(BOTH ' ' FROM sender) AS sender,
        lower(trim(BOTH ' ' FROM sender)) AS sender_lower,
        trim(BOTH ' ' FROM receiver) AS receiver,
        lower(trim(BOTH ' ' FROM receiver)) AS receiver_lower,
        {{ fix_mojibake('message_body') }} AS message_body,
        trim(BOTH ' ' FROM thread_id) AS thread_id,

        -- Preserve raw timestamp for auditability; parse all 6 formats as UTC DateTime64(3)
        timestamp AS timestamp_raw,
        {{ parse_utc_timestamp('timestamp') }} AS email_timestamp_utc,

        -- Convert Python-list strings into Array(String).
        -- Note: qualify raw column with `latest_bronze.` to avoid ClickHouse alias shadowing.
        {{ parse_py_list('latest_bronze.email_types') }} AS email_types,
        {{ parse_py_list('latest_bronze.product_types') }} AS product_types_raw,
        arrayDistinct(
            arrayMap(
                p -> {{ canonicalize_product('p') }},
                {{ parse_py_list('latest_bronze.product_types') }}
            )
        ) AS product_types,

        lower(trim(BOTH ' ' FROM email_status)) AS email_status,
        lower(trim(BOTH ' ' FROM email_criticality)) AS email_criticality,
        lower(trim(BOTH ' ' FROM agent_effectivity)) AS agent_effectivity,
        lower(trim(BOTH ' ' FROM agent_efficiency)) AS agent_efficiency,
        toFloat64OrNull(trim(BOTH ' ' FROM customer_satisfaction)) AS customer_satisfaction
    FROM latest_bronze
    WHERE _rn = 1
),

valid_rows AS (
    SELECT *
    FROM parsed
    WHERE email_timestamp_utc IS NOT NULL
      AND thread_id != ''
      AND sender != ''
      AND message_body != ''
      AND email_status IN ('ongoing', 'completed')
      AND email_criticality IN ('low', 'medium', 'high')
      AND agent_effectivity IN ('very low', 'low', 'medium', 'high', 'very high')
      AND agent_efficiency IN ('very low', 'low', 'medium', 'high', 'very high')
      AND length(email_types) > 0
      AND arrayAll(x -> x IN ('inquiry', 'issue', 'suggestion', 'other matter'), email_types)
      AND length(product_types) > 0
      AND arrayAll(
          x -> x IN ('API Development', 'API Monitoring', 'Cloud Management', 'IAM Service', 'Mercury Language'),
          product_types
      )
      AND customer_satisfaction IS NOT NULL
      AND customer_satisfaction >= -1.0
      AND customer_satisfaction <= 1.0
)

SELECT
    -- Deterministic unique business key:
    -- SHA-256(thread_id | utc_timestamp_iso | sender | md5(cleaned_body))
    lower(hex(SHA256(
        concat(
            thread_id,
            '|',
            concat(
                formatDateTime(assumeNotNull(email_timestamp_utc), '%Y-%m-%dT%H:%i:%S', 'UTC'),
                '.',
                leftPad(toString(toUInt64(toUnixTimestamp64Milli(assumeNotNull(email_timestamp_utc))) % 1000), 3, '0'),
                'Z'
            ),
            '|',
            sender,
            '|',
            lower(hex(MD5(message_body)))
        )
    ))) AS email_key,

    _baserow_row_id,
    _source,
    _extracted_at,
    _batch_id,

    thread_id,
    assumeNotNull(email_timestamp_utc) AS email_timestamp_utc,
    toDate(assumeNotNull(email_timestamp_utc)) AS email_date_utc,
    timestamp_raw,
    subject,
    sender,
    sender_lower,
    receiver,
    receiver_lower,
    message_body,
    lengthUTF8(message_body) AS message_length_chars,
    email_types,
    email_types[1] AS primary_email_type,
    email_status,
    email_criticality,
    product_types,
    product_types_raw,
    length(product_types) AS product_count,
    agent_effectivity,
    agent_efficiency,
    assumeNotNull(customer_satisfaction) AS customer_satisfaction
FROM valid_rows
