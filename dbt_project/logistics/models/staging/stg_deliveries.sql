WITH source AS (
    SELECT * FROM {{ source('warehouse', 'fact_deliveries') }}
)

SELECT
    delivery_id,
    shipment_id,
    attempt_number,
    LOWER(status)                               AS status,
    driver_id,
    attempted_at,
    failure_reason,
    delivery_notes,
    recipient_name,
    is_success,
    attempt_hour,
    CASE
        WHEN attempt_hour BETWEEN 6  AND 12 THEN 'morning'
        WHEN attempt_hour BETWEEN 12 AND 17 THEN 'afternoon'
        WHEN attempt_hour BETWEEN 17 AND 21 THEN 'evening'
        ELSE 'night'
    END                                         AS time_of_day,
    ingested_at,
    NOW()                                       AS transformed_at
FROM source
WHERE delivery_id IS NOT NULL
  AND shipment_id IS NOT NULL