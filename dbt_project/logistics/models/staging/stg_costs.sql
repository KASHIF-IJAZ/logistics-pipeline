WITH source AS (
    SELECT * FROM {{ source('warehouse', 'fact_costs') }}
)

SELECT
    cost_id,
    shipment_id,
    route_id,
    vehicle_id,
    base_cost_usd,
    fuel_surcharge_usd,
    handling_fee_usd,
    customs_fee_usd,
    total_cost_usd,
    cost_per_kg_usd,
    billed_at,
    -- Derived
    ROUND((fuel_surcharge_usd /
        NULLIF(total_cost_usd, 0) * 100)::numeric, 2)  AS fuel_pct_of_total,
    ROUND((customs_fee_usd /
        NULLIF(total_cost_usd, 0) * 100)::numeric, 2)  AS customs_pct_of_total,
    CASE
        WHEN total_cost_usd < 1000              THEN 'low'
        WHEN total_cost_usd < 5000              THEN 'medium'
        WHEN total_cost_usd < 10000             THEN 'high'
        ELSE 'premium'
    END                                         AS cost_tier,
    ingested_at,
    NOW()                                       AS transformed_at
FROM source
WHERE cost_id        IS NOT NULL
  AND total_cost_usd  > 0