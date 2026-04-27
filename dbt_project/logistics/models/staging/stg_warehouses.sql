WITH source AS (
    SELECT * FROM {{ source('warehouse', 'dim_warehouses') }}
)

SELECT
    warehouse_id,
    TRIM(warehouse_name)                        AS warehouse_name,
    TRIM(city)                                  AS city,
    TRIM(region)                                AS region,
    TRIM(country)                               AS country,
    latitude,
    longitude,
    LOWER(warehouse_type)                       AS warehouse_type,
    capacity_pallets,
    operating_cost_usd_day,
    sla_hours,
    is_active,
    opened_date,
    ingested_at,
    NOW()                                       AS transformed_at
FROM source
WHERE warehouse_id IS NOT NULL
  AND is_active    = TRUE