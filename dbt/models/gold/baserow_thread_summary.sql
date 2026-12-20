{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='thread_id'
    )
}}

-- Gold mart: One summary row per email thread (collapsing the 2,259 emails into 671 threads).

SELECT
    thread_id,
    count() AS email_count,
    min(email_timestamp_utc) AS first_email_utc,
    max(email_timestamp_utc) AS last_email_utc,
    round((toUnixTimestamp64Milli(max(email_timestamp_utc)) - toUnixTimestamp64Milli(min(email_timestamp_utc))) / 3600000.0, 2) AS duration_hours,
    uniqExact(sender_lower) AS distinct_senders,
    argMax(email_status, email_timestamp_utc) AS latest_status,
    argMax(email_criticality, email_timestamp_utc) AS latest_criticality,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    arraySort(arrayDistinct(arrayFlatten(groupArray(product_types)))) AS products_mentioned,
    arraySort(arrayDistinct(arrayFlatten(groupArray(email_types)))) AS email_types_in_thread
FROM {{ ref('emails_baserow') }}
GROUP BY thread_id
ORDER BY last_email_utc DESC
