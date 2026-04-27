/*
  mart_delivery_performance.sql

  Business question: How are we performing on deliveries?

  Key KPIs:
  - On-time delivery rate by carrier, region, priority
  - Average delay days
  - Delivery success rate
  - SLA breach analysis
*/
WITH shipments AS (
    SELECT * FROM {{ ref('stg_shipments') }}
    WHERE status = 'delivered'
),

deliveries AS (
    SELECT * FROM {{ ref('stg_deliveries') }}
),

routes AS (
    SELECT * FROM {{ source('warehouse', 'dim_routes') }}
),

vehicles AS (
    SELECT * FROM {{ source('warehouse', 'dim_vehicles') }}
),

warehouses AS (
    SELECT * FROM {{ ref('stg_warehouses') }}
),

joined AS (
    SELECT
        s.shipment_id,
        s.priority,
        s.delivery_outcome,
        s.is_on_time,
        s.delay_days,
        s.transit_days_actual,
        s.transit_days_sla,
        s.total_value_usd,
        s.created_at,
        s.actual_delivery_date,
        s.ship_year,
        s.ship_month,
        s.ship_week,
        r.origin_city,
        r.destination_city,
        r.distance_km,
        r.is_international,
        r.route_type,
        v.carrier,
        v.vehicle_type,
        w.region                                AS origin_region,
        w.country                               AS origin_country,
        COUNT(d.delivery_id)                    AS delivery_attempts,
        SUM(CASE WHEN d.is_success
                 THEN 1 ELSE 0 END)             AS successful_attempts
    FROM shipments s
    LEFT JOIN routes    r ON s.route_id   = r.route_id
    LEFT JOIN vehicles  v ON s.vehicle_id = v.vehicle_id
    LEFT JOIN warehouses w ON s.origin_warehouse_id = w.warehouse_id
    LEFT JOIN deliveries d ON s.shipment_id = d.shipment_id
    GROUP BY
        s.shipment_id, s.priority, s.delivery_outcome,
        s.is_on_time, s.delay_days, s.transit_days_actual,
        s.transit_days_sla, s.total_value_usd, s.created_at,
        s.actual_delivery_date, s.ship_year, s.ship_month,
        s.ship_week, r.origin_city, r.destination_city,
        r.distance_km, r.is_international, r.route_type,
        v.carrier, v.vehicle_type, w.region, w.country
)

SELECT
    *,
    NOW()                                       AS built_at
FROM joined