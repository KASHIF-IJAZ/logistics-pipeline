/*
  mart_carrier_performance.sql

  Business question: Which carrier gives us the best service?

  Key KPIs:
  - On-time rate by carrier
  - Average cost by carrier
  - Delay analysis
  - Volume by carrier
*/
SELECT
    v.carrier,
    v.vehicle_type,
    COUNT(DISTINCT s.shipment_id)               AS total_shipments,
    SUM(CASE WHEN s.status = 'delivered'
             THEN 1 ELSE 0 END)                 AS delivered,
    SUM(CASE WHEN s.is_on_time = TRUE
             THEN 1 ELSE 0 END)                 AS on_time,
    ROUND((100.0 *
        SUM(CASE WHEN s.is_on_time = TRUE
                 THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN s.status = 'delivered'
                        THEN 1 ELSE 0 END), 0))::numeric, 1)
                                                AS on_time_pct,
    ROUND(AVG(CASE WHEN s.delay_days IS NOT NULL
                   THEN s.delay_days END)::numeric, 1) AS avg_delay_days,
    ROUND(AVG(c.total_cost_usd)::numeric, 2)    AS avg_cost_usd,
    ROUND(AVG(c.cost_per_kg_usd)::numeric, 4)   AS avg_cost_per_kg,
    ROUND(SUM(c.total_cost_usd)::numeric, 2)    AS total_revenue_usd,
    COUNT(DISTINCT s.route_id)                  AS routes_served,
    NOW()                                       AS built_at
FROM {{ ref('stg_shipments') }}     s
LEFT JOIN {{ source('warehouse', 'dim_vehicles') }} v
       ON s.vehicle_id = v.vehicle_id
LEFT JOIN {{ ref('stg_costs') }}    c
       ON s.shipment_id = c.shipment_id
GROUP BY v.carrier, v.vehicle_type
ORDER BY on_time_pct DESC NULLS LAST