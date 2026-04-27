WITH source AS (
    SELECT * FROM {{ source('warehouse', 'fact_inventory') }}
)

SELECT
    inventory_id,
    warehouse_id,
    product_id,
    snapshot_date,
    quantity_units,
    quantity_pallets,
    ROUND(utilization_pct::numeric, 1)          AS utilization_pct,
    reorder_triggered,
    CASE
        WHEN utilization_pct >= 90              THEN 'critical'
        WHEN utilization_pct >= 75              THEN 'high'
        WHEN utilization_pct >= 50              THEN 'normal'
        ELSE 'low'
    END                                         AS utilization_status,
    ingested_at,
    NOW()                                       AS transformed_at
FROM source
WHERE inventory_id   IS NOT NULL
  AND quantity_units >= 0