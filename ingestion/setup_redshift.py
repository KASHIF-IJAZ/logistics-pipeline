"""
Sets up PostgreSQL data warehouse schema.
Identical SQL to Redshift — same concepts, zero cost.

Star schema:
- 4 dimension tables (DISTSTYLE ALL equivalent = small lookup tables)
- 4 fact tables (large transactional tables)
- 3 analytics views (pre-joined for dashboard queries)
"""
import psycopg2
import os
from dotenv import load_dotenv

load_dotenv()

def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST"),
        port=os.getenv("PG_PORT"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASSWORD"),
    )

DDL = [

"CREATE SCHEMA IF NOT EXISTS staging",
"CREATE SCHEMA IF NOT EXISTS warehouse",
"CREATE SCHEMA IF NOT EXISTS analytics",

"""
CREATE TABLE IF NOT EXISTS warehouse.dim_warehouses (
    warehouse_id            VARCHAR(10)     NOT NULL,
    warehouse_name          VARCHAR(100),
    city                    VARCHAR(50),
    region                  VARCHAR(20),
    country                 VARCHAR(50),
    latitude                FLOAT,
    longitude               FLOAT,
    warehouse_type          VARCHAR(30),
    capacity_pallets        INTEGER,
    operating_cost_usd_day  FLOAT,
    sla_hours               INTEGER,
    is_active               BOOLEAN,
    opened_date             DATE,
    ingested_at             TIMESTAMP,
    PRIMARY KEY (warehouse_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.dim_vehicles (
    vehicle_id              VARCHAR(10)     NOT NULL,
    vehicle_type            VARCHAR(20),
    carrier                 VARCHAR(30),
    capacity_kg             FLOAT,
    cost_per_km_usd         FLOAT,
    avg_speed_kmh           INTEGER,
    registration            VARCHAR(20),
    is_active               BOOLEAN,
    ingested_at             TIMESTAMP,
    PRIMARY KEY (vehicle_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.dim_products (
    product_id              VARCHAR(10)     NOT NULL,
    product_name            VARCHAR(100),
    sku                     VARCHAR(20),
    category                VARCHAR(30),
    weight_kg               FLOAT,
    value_usd               FLOAT,
    is_hazardous            BOOLEAN,
    requires_cold_chain     BOOLEAN,
    dimensions_cm           VARCHAR(30),
    ingested_at             TIMESTAMP,
    PRIMARY KEY (product_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.dim_routes (
    route_id                    VARCHAR(10)     NOT NULL,
    origin_warehouse_id         VARCHAR(10),
    destination_warehouse_id    VARCHAR(10),
    origin_city                 VARCHAR(50),
    destination_city            VARCHAR(50),
    distance_km                 FLOAT,
    standard_transit_days       INTEGER,
    is_international            BOOLEAN,
    route_type                  VARCHAR(20),
    is_active                   BOOLEAN,
    ingested_at                 TIMESTAMP,
    PRIMARY KEY (route_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.fact_shipments (
    shipment_id             VARCHAR(40)     NOT NULL,
    route_id                VARCHAR(10),
    origin_warehouse_id     VARCHAR(10),
    dest_warehouse_id       VARCHAR(10),
    vehicle_id              VARCHAR(10),
    product_id              VARCHAR(10),
    customer_id             VARCHAR(20),
    customer_name           VARCHAR(100),
    customer_email          VARCHAR(100),
    num_items               INTEGER,
    total_weight_kg         FLOAT,
    total_value_usd         FLOAT,
    priority                VARCHAR(20),
    status                  VARCHAR(20),
    created_at              TIMESTAMP,
    sla_date                TIMESTAMP,
    actual_delivery_date    TIMESTAMP,
    is_on_time              BOOLEAN,
    transit_days_actual     INTEGER,
    transit_days_sla        INTEGER,
    ship_year               INTEGER,
    ship_month              INTEGER,
    ship_week               INTEGER,
    ship_day_of_week        INTEGER,
    is_late                 BOOLEAN,
    delay_days              INTEGER,
    dq_flag                 VARCHAR(50),
    ingested_at             TIMESTAMP,
    transformed_at          TIMESTAMP,
    PRIMARY KEY (shipment_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.fact_deliveries (
    delivery_id             VARCHAR(40)     NOT NULL,
    shipment_id             VARCHAR(40),
    attempt_number          INTEGER,
    status                  VARCHAR(30),
    driver_id               VARCHAR(10),
    attempted_at            TIMESTAMP,
    failure_reason          VARCHAR(50),
    delivery_notes          VARCHAR(200),
    recipient_name          VARCHAR(100),
    is_success              BOOLEAN,
    attempt_hour            INTEGER,
    ingested_at             TIMESTAMP,
    transformed_at          TIMESTAMP,
    PRIMARY KEY (delivery_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.fact_costs (
    cost_id                 VARCHAR(40)     NOT NULL,
    shipment_id             VARCHAR(40),
    route_id                VARCHAR(10),
    vehicle_id              VARCHAR(10),
    base_cost_usd           FLOAT,
    fuel_surcharge_usd      FLOAT,
    handling_fee_usd        FLOAT,
    customs_fee_usd         FLOAT,
    total_cost_usd          FLOAT,
    cost_per_kg_usd         FLOAT,
    billed_at               TIMESTAMP,
    ingested_at             TIMESTAMP,
    transformed_at          TIMESTAMP,
    PRIMARY KEY (cost_id)
)
""",

"""
CREATE TABLE IF NOT EXISTS warehouse.fact_inventory (
    inventory_id            VARCHAR(40)     NOT NULL,
    warehouse_id            VARCHAR(10),
    product_id              VARCHAR(10),
    snapshot_date           DATE,
    quantity_units          INTEGER,
    quantity_pallets        INTEGER,
    utilization_pct         FLOAT,
    reorder_triggered       BOOLEAN,
    ingested_at             TIMESTAMP,
    PRIMARY KEY (inventory_id)
)
""",

"""
CREATE OR REPLACE VIEW analytics.vw_delivery_performance AS
SELECT
    s.shipment_id,
    s.priority,
    s.status,
    s.created_at,
    s.actual_delivery_date,
    s.is_on_time,
    s.delay_days,
    s.transit_days_actual,
    s.transit_days_sla,
    s.total_value_usd,
    r.origin_city,
    r.destination_city,
    r.distance_km,
    r.is_international,
    r.route_type,
    v.carrier,
    v.vehicle_type,
    p.category          AS product_category,
    w.region            AS origin_region
FROM warehouse.fact_shipments s
LEFT JOIN warehouse.dim_routes     r ON s.route_id   = r.route_id
LEFT JOIN warehouse.dim_vehicles   v ON s.vehicle_id = v.vehicle_id
LEFT JOIN warehouse.dim_products   p ON s.product_id = p.product_id
LEFT JOIN warehouse.dim_warehouses w ON s.origin_warehouse_id = w.warehouse_id
WHERE s.status = 'delivered'
""",

"""
CREATE OR REPLACE VIEW analytics.vw_cost_analysis AS
SELECT
    c.cost_id,
    c.shipment_id,
    c.total_cost_usd,
    c.cost_per_kg_usd,
    c.base_cost_usd,
    c.customs_fee_usd,
    s.total_weight_kg,
    s.total_value_usd,
    s.priority,
    r.distance_km,
    r.is_international,
    r.route_type,
    r.origin_city,
    r.destination_city,
    v.carrier,
    v.vehicle_type
FROM warehouse.fact_costs c
LEFT JOIN warehouse.fact_shipments s ON c.shipment_id = s.shipment_id
LEFT JOIN warehouse.dim_routes     r ON c.route_id    = r.route_id
LEFT JOIN warehouse.dim_vehicles   v ON c.vehicle_id  = v.vehicle_id
""",

"""
CREATE OR REPLACE VIEW analytics.vw_warehouse_utilization AS
SELECT
    i.snapshot_date,
    i.warehouse_id,
    w.warehouse_name,
    w.city,
    w.region,
    w.country,
    w.warehouse_type,
    w.capacity_pallets,
    SUM(i.quantity_pallets)         AS total_pallets_used,
    AVG(i.utilization_pct)          AS avg_utilization_pct,
    SUM(CASE WHEN i.reorder_triggered
             THEN 1 ELSE 0 END)     AS reorder_alerts,
    COUNT(DISTINCT i.product_id)    AS unique_products
FROM warehouse.fact_inventory i
LEFT JOIN warehouse.dim_warehouses w ON i.warehouse_id = w.warehouse_id
GROUP BY
    i.snapshot_date, i.warehouse_id, w.warehouse_name,
    w.city, w.region, w.country, w.warehouse_type,
    w.capacity_pallets
""",
]

def setup_schema():
    print("\n" + "="*55)
    print("  Setting up PostgreSQL Schema")
    print("="*55)

    con = get_connection()
    cur = con.cursor()

    for i, ddl in enumerate(DDL, 1):
        name = ddl.strip().split("\n")[0][:60]
        try:
            cur.execute(ddl)
            con.commit()
            print(f"  [{i:02d}] OK  {name}")
        except Exception as e:
            con.rollback()
            print(f"  [{i:02d}] ERR {name}: {e}")

    cur.close()
    con.close()
    print("\n  ✅ PostgreSQL schema ready")
    print("  Schemas: staging, warehouse, analytics")
    print("  Tables:  4 dimensions + 4 facts")
    print("  Views:   3 analytics views")

if __name__ == "__main__":
    setup_schema()