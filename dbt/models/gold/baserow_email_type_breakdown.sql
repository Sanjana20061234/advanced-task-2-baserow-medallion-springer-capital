{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='(email_type, email_status)'
    )
}}

-- Gold KPI: Breakdown by email type and status (inquiry, issue, suggestion, other matter).

SELECT
    email_type,
    email_status,
    count() AS email_count,
    uniqExact(thread_id) AS distinct_threads,
    countIf(email_criticality = 'high') AS high_criticality_count,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    round(avg(message_length_chars), 1) AS avg_message_length_chars
FROM {{ ref('emails_baserow') }}
ARRAY JOIN email_types AS email_type
GROUP BY email_type, email_status
ORDER BY email_type, email_status
