{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='email_date_utc'
    )
}}

-- Gold KPI: Daily email volume, status split, criticality split, and avg satisfaction.

SELECT
    email_date_utc,
    count() AS email_count,
    uniqExact(thread_id) AS distinct_threads,
    countIf(email_status = 'completed') AS completed_count,
    countIf(email_status = 'ongoing') AS ongoing_count,
    countIf(email_criticality = 'high') AS high_criticality_count,
    countIf(email_criticality = 'medium') AS medium_criticality_count,
    countIf(email_criticality = 'low') AS low_criticality_count,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    round(min(customer_satisfaction), 4) AS min_customer_satisfaction,
    round(max(customer_satisfaction), 4) AS max_customer_satisfaction
FROM {{ ref('emails_baserow') }}
GROUP BY email_date_utc
ORDER BY email_date_utc
