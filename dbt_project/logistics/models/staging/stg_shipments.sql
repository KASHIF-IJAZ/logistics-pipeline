/*
  stg_shipments.sql
  Cleans and enriches shipments from the warehouse layer.
  Adds business-friendly derived columns.
*/
WITH source AS (
    SELECT * FROM {{ source('warehouse', 'fact_shipments') }}
),

enriched AS (
    SELECT
        shipment_id,
        route_id,
        origin_warehouse_id,
        dest_warehouse_id,
        vehicle_id,
        product_id,
        customer_id,
        TRIM(customer_name)                     AS customer_name,
        LOWER(TRIM(customer_email))             AS customer_email,
        num_items,
        total_weight_kg,
        total_value_usd,
        LOWER(priority)                         AS priority,
        LOWER(status)                           AS status,
        created_at,
        sla_date,
        actual_delivery_date,
        is_on_time,
        transit_days_actual,
        transit_days_sla,
        ship_year,
        ship_month,
        ship_week,
        ship_day_of_week,
        is_late,
        delay_days,
        dq_flag,
        ingested_at,
        -- Derived columns
        CASE
            WHEN priority = 'overnight' THEN 1
            WHEN priority = 'express'   THEN 2
            WHEN priority = 'standard'  THEN 3
            ELSE 4
        END                                     AS priority_rank,
        CASE
            WHEN status = 'delivered'
             AND is_on_time = TRUE              THEN 'on_time'
            WHEN status = 'delivered'
             AND is_on_time = FALSE             THEN 'late'
            WHEN status = 'in_transit'          THEN 'in_transit'
            WHEN status = 'delayed'             THEN 'delayed'
            ELSE status
        END                                     AS delivery_outcome,
        total_value_usd / NULLIF(num_items, 0)  AS avg_item_value,
        total_value_usd /
            NULLIF(total_weight_kg, 0)          AS value_per_kg,
        NOW()                                   AS transformed_at
    FROM source
    WHERE shipment_id IS NOT NULL
      AND route_id    IS NOT NULL
      AND vehicle_id  IS NOT NULL
)

SELECT * FROM enriched