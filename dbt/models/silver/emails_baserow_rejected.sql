{{
    config(
        materialized='table',
        schema='silver',
        engine='ReplacingMergeTree(_extracted_at)',
        order_by='_baserow_row_id',
        post_hook='OPTIMIZE TABLE {{ this }} FINAL'
    )
}}

-- Quarantine table for any latest-version Baserow row failing silver quality rules.
-- Nothing is silently dropped: silver + rejected always equals distinct bronze row IDs.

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
        {{ fix_mojibake('subject') }} AS subject,
        trim(BOTH ' ' FROM sender) AS sender,
        trim(BOTH ' ' FROM receiver) AS receiver,
        {{ fix_mojibake('message_body') }} AS message_body,
        trim(BOTH ' ' FROM thread_id) AS thread_id,
        timestamp AS timestamp_raw,
        {{ parse_utc_timestamp('timestamp') }} AS email_timestamp_utc,
        {{ parse_py_list('email_types') }} AS email_types,
        arrayDistinct(
            arrayMap(
                p -> {{ canonicalize_product('p') }},
                {{ parse_py_list('product_types') }}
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

with_reasons AS (
    SELECT
        *,
        arrayStringConcat(
            arrayFilter(
                r -> r != '',
                [
                    if(email_timestamp_utc IS NULL, 'invalid_timestamp', ''),
                    if(thread_id = '', 'missing_thread_id', ''),
                    if(sender = '', 'missing_sender', ''),
                    if(message_body = '', 'empty_message_body', ''),
                    if(email_status NOT IN ('ongoing', 'completed'), 'invalid_email_status', ''),
                    if(email_criticality NOT IN ('low', 'medium', 'high'), 'invalid_email_criticality', ''),
                    if(agent_effectivity NOT IN ('very low', 'low', 'medium', 'high', 'very high'), 'invalid_agent_effectivity', ''),
                    if(agent_efficiency NOT IN ('very low', 'low', 'medium', 'high', 'very high'), 'invalid_agent_efficiency', ''),
                    if(length(email_types) = 0 OR NOT arrayAll(x -> x IN ('inquiry', 'issue', 'suggestion', 'other matter'), email_types), 'invalid_email_types', ''),
                    if(length(product_types) = 0 OR NOT arrayAll(x -> x IN ('API Development', 'API Monitoring', 'Cloud Management', 'IAM Service', 'Mercury Language'), product_types), 'invalid_product_types', ''),
                    if(customer_satisfaction IS NULL OR customer_satisfaction < -1.0 OR customer_satisfaction > 1.0, 'invalid_customer_satisfaction', '')
                ]
            ),
            ';'
        ) AS reject_reason
    FROM parsed
)

SELECT
    _baserow_row_id,
    _source,
    _extracted_at,
    _batch_id,
    thread_id,
    timestamp_raw,
    subject,
    sender,
    receiver,
    email_status,
    email_criticality,
    agent_effectivity,
    agent_efficiency,
    customer_satisfaction,
    reject_reason
FROM with_reasons
WHERE reject_reason != ''
