# Logistics Supply Chain Analytics Pipeline

A production-grade, end-to-end data engineering pipeline for global
logistics analytics. Processes shipment, delivery, inventory, and
cost data through AWS Glue ETL, a PostgreSQL data warehouse, Apache
Airflow orchestration, dbt transformations, and a live KPI dashboard.

---

## Architecture

```
Simulated Data (Python/Faker)
         │
         ▼
┌─────────────────────┐
│   Bronze Layer       │  Parquet files, Hive partitioned
│   Local + AWS S3     │  8 tables: 4 facts + 4 dimensions
└──────────┬──────────┘
           │  AWS Glue ETL
           ▼
┌─────────────────────┐
│   Silver Layer       │  Cleaned, typed, enriched
│   AWS S3             │  Glue managed PySpark jobs
└──────────┬──────────┘
           │  Python bulk load
           ▼
┌─────────────────────┐
│   PostgreSQL         │  Star schema data warehouse
│   Warehouse          │  warehouse + analytics schemas
└──────────┬──────────┘
           │  dbt Core
           ▼
┌─────────────────────┐
│   dbt Gold Layer     │  mart_delivery_performance
│   (dbt_analytics)    │  mart_cost_analysis
│                      │  mart_warehouse_kpis
│                      │  mart_carrier_performance
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐     ┌──────────────────────┐
│   HTML Dashboard     │     │   Apache Airflow      │
│   Chart.js KPIs      │     │   Scheduled DAG       │
└─────────────────────┘     └──────────────────────┘
```

## Tech Stack

| Layer | Tool | Purpose |
|---|---|---|
| Simulation | Python, Faker | 8-table logistics data model |
| Cloud storage | AWS S3 | Bronze + silver data lake |
| Schema catalog | AWS Glue Crawler | Auto-detect Parquet schemas |
| ETL | AWS Glue Jobs | Managed PySpark transformations |
| Warehouse | PostgreSQL (Docker) | Star schema data warehouse |
| Orchestration | Apache Airflow | DAG with task groups + XCom |
| Transformation | dbt Core | SQL models + 40 automated tests |
| Dashboard | Chart.js HTML | Live logistics KPI dashboard |
| Query engine | DuckDB | Local Parquet queries |

---

## Data Model

### Dimension tables
| Table | Rows | Description |
|---|---|---|
| dim_warehouses | 10 | Locations, capacity, SLA hours |
| dim_vehicles | 50 | Fleet, carriers, cost per km |
| dim_products | 200 | SKUs, categories, weight, value |
| dim_routes | ~27 | Origin-destination pairs, distance |

### Fact tables
| Table | Rows | Description |
|---|---|---|
| fact_shipments | 5,000 | One row per shipment with SLA |
| fact_deliveries | 8,000 | Delivery attempts per shipment |
| fact_inventory | ~4,500 | Daily warehouse stock snapshots |
| fact_costs | 5,000 | Itemized shipping costs |

### dbt Gold layer
| Model | Description |
|---|---|
| mart_delivery_performance | On-time rate, delay analysis by carrier/route |
| mart_cost_analysis | Cost per kg, fuel/customs breakdown |
| mart_warehouse_kpis | Utilization, reorder alerts, throughput |
| mart_carrier_performance | Carrier ranking by SLA and cost |

---

## Project Structure

```
logistics-pipeline/
├── ingestion/
│   ├── generate_dimensions.py    # Warehouse, vehicle, product, route data
│   ├── generate_facts.py         # Shipments, deliveries, inventory, costs
│   ├── run_ingestion.py          # Full ingestion orchestrator
│   ├── upload_to_s3.py           # Bronze layer → AWS S3
│   ├── setup_glue.py             # Glue database + crawlers
│   ├── deploy_glue_job.py        # Deploy + run Glue ETL job
│   ├── glue_jobs/
│   │   └── bronze_to_silver.py   # PySpark ETL on AWS Glue
│   ├── setup_redshift.py         # PostgreSQL schema setup
│   ├── load_redshift.py          # Silver → PostgreSQL warehouse
│   └── verify_bronze.py          # Bronze layer validation
├── airflow/
│   ├── docker-compose.yml        # Airflow + Postgres containers
│   ├── requirements.txt          # Airflow dependencies
│   └── dags/
│       └── logistics_pipeline.py # Full pipeline DAG
├── dbt_project/logistics/
│   ├── models/
│   │   ├── staging/              # Silver layer (5 models)
│   │   └── marts/                # Gold layer (4 models)
│   └── dbt_project.yml
├── tests/
│   ├── create_dashboard.py       # HTML dashboard generator
│   └── verify_dbt.py             # Gold layer verification
├── docs/
│   └── architecture.md
├── data/                         # Gitignored
├── .env                          # Gitignored
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Getting Started

### Prerequisites
- Python 3.9+
- Docker Desktop
- AWS account (free tier)

### Installation

```bash
git clone https://github.com/KASHIF-IJAZ/logistics-pipeline.git
cd logistics-pipeline
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### Run full pipeline

```bash
# 1. Generate data
python ingestion\run_ingestion.py

# 2. Upload to S3
python ingestion\upload_to_s3.py

# 3. Run Glue ETL
python ingestion\deploy_glue_job.py

# 4. Load warehouse
python ingestion\setup_redshift.py
python ingestion\load_redshift.py

# 5. Run dbt
cd dbt_project\logistics
dbt run
dbt test

# 6. Generate dashboard
cd ..\..
python tests\create_dashboard.py
start data\dashboard.html
```

### Start Airflow

```bash
cd airflow
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler airflow-postgres
```

Open `http://localhost:8080` → enable `logistics_pipeline` → trigger

---

## Key Concepts Demonstrated

- **Star schema** — 4 fact + 4 dimension tables with proper relationships
- **AWS Glue** — managed PySpark ETL, serverless cluster, Data Catalog
- **Glue Crawler** — automatic schema detection from S3 Parquet files
- **Apache Airflow** — DAG with TaskGroups, XCom, retries, callbacks
- **dbt on PostgreSQL** — SQL models, 40 tests, lineage graph
- **Hive partitioning** — date-based S3 folder structure
- **SLA tracking** — on-time delivery rate, delay days, breach analysis
- **Cost modeling** — base + fuel + handling + customs per shipment

---

## Dashboard KPIs

- Weekly shipment volume and on-time trend
- Carrier on-time rate comparison
- Delivery outcome breakdown (on-time, late, failed)
- Average cost by route type (ground vs air)
- Warehouse utilization by location
- Carrier performance table with color-coded SLA status

---

## Author

**Kashif Ijaz** — Data Engineer
- Project 1: E-Commerce Analytics Pipeline
- Project 2: Social Media Analytics Pipeline
- Project 3: Logistics Supply Chain Pipeline

GitHub: https://github.com/KASHIF-IJAZ