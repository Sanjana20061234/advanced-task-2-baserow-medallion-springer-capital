-- Custom test: every element in product_types must be one of the 5 canonical product names.

SELECT _baserow_row_id, product_types
FROM {{ ref('emails_baserow') }}
WHERE NOT arrayAll(
    p -> p IN (
        'API Development',
        'API Monitoring',
        'Cloud Management',
        'IAM Service',
        'Mercury Language'
    ),
    product_types
)
