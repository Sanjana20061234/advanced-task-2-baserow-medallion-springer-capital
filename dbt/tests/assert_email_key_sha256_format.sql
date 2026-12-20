-- Custom test: every email_key must be a 64-character lowercase SHA-256 hex digest.

SELECT _baserow_row_id, email_key
FROM {{ ref('emails_baserow') }}
WHERE NOT match(email_key, '^[0-9a-f]{64}$')
