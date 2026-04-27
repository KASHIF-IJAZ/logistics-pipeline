WITH inventory AS (
    SELECT * FROM {{ ref('stg_inventory') }}
),

warehouses AS (
    SELECT * FROM {{ ref('stg_warehouses') }}
),

shipment_volumes AS (
    SELECT
        origin_warehouse_id                     AS warehouse_id,
        COUNT(*)                                AS outbound_shipments,
        SUM(total_weight_kg)                    AS total_outbound_kg,
        SUM(total_value_usd)                    AS total_outbound_value
    FROM {{ ref('stg_shipments') }}
    GROUP BY origin_warehouse_id
),

inventory_summary AS (
    SELECT
        warehouse_id,
        AVG(utilization_pct)                    AS avg_utilization_pct,
        MAX(utilization_pct)                    AS max_utilization_pct,
        MIN(utilization_pct)                    AS min_utilization_pct,
        SUM(CASE WHEN reorder_triggered
                 THEN 1 ELSE 0 END)             AS total_reorder_alerts,
        COUNT(DISTINCT snapshot_date)           AS days_tracked,
        COUNT(DISTINCT product_id)              AS unique_products
    FROM inventory
    GROUP BY warehouse_id
)

SELECT
    w.warehouse_id,
    w.warehouse_name,
    w.city,
    w.region,
    w.country,
    w.warehouse_type,
    w.capacity_pallets,
    w.operating_cost_usd_day,
    w.sla_hours,
    ROUND(i.avg_utilization_pct::numeric, 1)    AS avg_utilization_pct,
    ROUND(i.max_utilization_pct::numeric, 1)    AS max_utilization_pct,
    ROUND(i.min_utilization_pct::numeric, 1)    AS min_utilization_pct,
    i.total_reorder_alerts,
    i.days_tracked,
    i.unique_products,
    COALESCE(sv.outbound_shipments, 0)          AS outbound_shipments,
    COALESCE(sv.total_outbound_kg, 0)           AS total_outbound_kg,
    COALESCE(sv.total_outbound_value, 0)        AS total_outbound_value,
    ROUND((w.operating_cost_usd_day /
        NULLIF(sv.outbound_shipments, 0))::numeric, 2) AS cost_per_shipment,
    NOW()                                       AS built_at
FROM warehouses w
LEFT JOIN inventory_summary  i  ON w.warehouse_id = i.warehouse_id
LEFT JOIN shipment_volumes   sv ON w.warehouse_id = sv.warehouse_id
