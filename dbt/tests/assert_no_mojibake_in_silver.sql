-- Custom test: no known UTF-8/Windows-1252 mojibake sequences remain in silver text columns.

SELECT _baserow_row_id, subject, message_body
FROM {{ ref('emails_baserow') }}
WHERE position(message_body, 'â€™') > 0
   OR position(message_body, 'â€˜') > 0
   OR position(message_body, 'â€œ') > 0
   OR position(message_body, 'â€“') > 0
   OR position(message_body, 'â€”') > 0
   OR position(subject, 'â€™') > 0
