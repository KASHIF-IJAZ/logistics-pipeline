/*
  mart_cost_analysis.sql

  Business question: What does it cost to ship?

  Key KPIs:
  - Cost per shipment by carrier, route, vehicle type
  - Cost per kg
  - Fuel and customs as percentage of total
  - Cost efficiency score
*/
WITH costs AS (
    SELECT * FROM {{ ref('stg_costs') }}
),

shipments AS (
    SELECT * FROM {{ ref('stg_shipments') }}
),

routes AS (
    SELECT * FROM {{ source('warehouse', 'dim_routes') }}
),

vehicles AS (
    SELECT * FROM {{ source('warehouse', 'dim_vehicles') }}
)

SELECT
    c.cost_id,
    c.shipment_id,
    c.total_cost_usd,
    c.cost_per_kg_usd,
    c.base_cost_usd,
    c.fuel_surcharge_usd,
    c.customs_fee_usd,
    c.handling_fee_usd,
    c.fuel_pct_of_total,
    c.customs_pct_of_total,
    c.cost_tier,
    c.billed_at,
    s.priority,
    s.status,
    s.total_weight_kg,
    s.total_value_usd                           AS shipment_value,
    s.num_items,
   ROUND((c.total_cost_usd /
        NULLIF(s.total_value_usd, 0) * 100)::numeric, 2) AS cost_as_pct_of_value,
    r.distance_km,
    r.is_international,
    r.route_type,
    r.origin_city,
    r.destination_city,
    v.carrier,
    v.vehicle_type,
    v.cost_per_km_usd                           AS vehicle_rate,
    NOW()                                       AS built_at
FROM costs c
LEFT JOIN shipments s ON c.shipment_id = s.shipment_id
LEFT JOIN routes    r ON c.route_id    = r.route_id
LEFT JOIN vehicles  v ON c.vehicle_id  = v.vehicle_id