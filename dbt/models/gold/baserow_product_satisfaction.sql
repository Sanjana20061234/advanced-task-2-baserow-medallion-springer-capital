{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='product_name'
    )
}}

-- Gold KPI: Satisfaction, criticality, and status metrics per canonical product.
-- Multi-product emails are exploded with ARRAY JOIN so each mentioned product counts.

SELECT
    product_name,
    count() AS email_mentions,
    uniqExact(thread_id) AS distinct_threads,
    countIf(email_status = 'completed') AS completed_count,
    countIf(email_status = 'ongoing') AS ongoing_count,
    countIf(email_criticality = 'high') AS high_criticality_count,
    round(avg(customer_satisfaction), 4) AS avg_customer_satisfaction,
    round(quantile(0.5)(customer_satisfaction), 4) AS median_customer_satisfaction,
    round(100.0 * countIf(email_status = 'completed') / count(), 2) AS completion_rate_pct
FROM {{ ref('emails_baserow') }}
ARRAY JOIN product_types AS product_name
GROUP BY product_name
ORDER BY email_mentions DESC
