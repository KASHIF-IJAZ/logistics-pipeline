# Pipeline Architecture

## Data Flow
Faker simulation
│
▼
Bronze Layer (local Parquet + AWS S3)
│  Hive partitioned: year=/month=/day=/
│
▼ AWS Glue Crawler
Glue Data Catalog (schema registry)
│
▼ AWS Glue ETL Job (PySpark)
Silver Layer (S3, cleaned Parquet)
│
▼ Python bulk load (psycopg2)
PostgreSQL Warehouse (star schema)
│  warehouse.fact_* + warehouse.dim_*
│
▼ dbt Core
Gold Layer (dbt_analytics_silver + dbt_analytics_gold)
│  stg_* models → mart_* models
│
▼
HTML KPI Dashboard (Chart.js)

## Star Schema
                dim_warehouses
                     │
dim_vehicles ──── fact_shipments ──── dim_products
│
dim_routes
│
fact_deliveries
fact_costs
fact_inventory

## Airflow DAG Structure
start
└── ingestion/
│     ├── generate_dimensions
│     └── generate_facts
└── s3_upload/
│     ├── upload_dimensions
│     └── upload_facts
└── glue_etl/
│     └── run_glue_etl
└── warehouse_load/
│     ├── load_dimensions
│     └── load_facts
└── quality_checks/
│     ├── check_row_counts
│     └── check_business_rules
└── pipeline_summary
└── end

## dbt Lineage
warehouse.fact_shipments  → stg_shipments  → mart_delivery_performance
warehouse.fact_deliveries → stg_deliveries → mart_delivery_performance
warehouse.fact_costs      → stg_costs      → mart_cost_analysis
→ mart_carrier_performance
warehouse.fact_inventory  → stg_inventory  → mart_warehouse_kpis
warehouse.dim_warehouses  → stg_warehouses → mart_warehouse_kpis
warehouse.dim_vehicles    ──────────────── → mart_carrier_performance
warehouse.dim_routes      ──────────────── → mart_delivery_performance

## AWS Services Used
- S3: Bronze + silver data lake storage
- Glue Crawler: Auto-detect Parquet schemas → Data Catalog
- Glue ETL Job: Managed PySpark bronze → silver transformation
- Glue Data Catalog: Central metadata store for all tables

## Tools Summary
| Tool | Version | Purpose |
|---|---|---|
| Python | 3.13 | Data generation, orchestration |
| Faker | 24.0.0 | Realistic logistics data simulation |
| Pandas + PyArrow | 2.0.3 + 14.0.1 | DataFrame operations, Parquet |
| DuckDB | 0.10.0 | Local SQL on Parquet files |
| boto3 | 1.28.0 | AWS SDK — S3, Glue, Athena |
| AWS Glue | managed | ETL + schema catalog |
| PostgreSQL | 15 | Cloud data warehouse (Docker) |
| psycopg2 | 2.9.9 | Python PostgreSQL driver |
| Apache Airflow | 2.8.1 | Pipeline DAG orchestration |
| dbt Core | 1.11.8 | SQL models + testing + lineage |
| dbt-postgres | 1.10.0 | dbt PostgreSQL adapter |
| Docker | latest | Container runtime |