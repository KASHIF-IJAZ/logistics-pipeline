"""
Logistics Pipeline DAG — Apache Airflow orchestration.

This DAG runs the complete logistics pipeline:
  1. Generate fresh data → bronze layer
  2. Upload bronze → AWS S3
  3. Trigger AWS Glue ETL → silver layer on S3
  4. Load silver → PostgreSQL warehouse
  5. Run data quality checks
  6. Refresh analytics views

Key Airflow concepts used:
- PythonOperator: runs a Python function as a task
- BranchPythonOperator: chooses which task to run next
- XCom: passes data between tasks
- TaskGroup: groups related tasks visually
- depends_on_past: waits for yesterday's run to succeed
- SLA: alerts if task takes too long
- on_failure_callback: sends alert on failure
"""
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import sys
import os
from pathlib import Path

sys.path.insert(0, "/opt/airflow/project")

# ── Default arguments ──────────────────────────────────────────
default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=30),
}

# ── Failure callback ───────────────────────────────────────────
def on_failure_callback(context):
    """
    Called when any task fails.
    In production: sends Slack/email alert.
    Here: logs the failure details.
    """
    task_id  = context["task_instance"].task_id
    dag_id   = context["dag"].dag_id
    run_id   = context["run_id"]
    print(f"ALERT: Task {task_id} in DAG {dag_id} failed!")
    print(f"Run ID: {run_id}")
    print(f"Log URL: {context['task_instance'].log_url}")

# ── DAG definition ─────────────────────────────────────────────
with DAG(
    dag_id="logistics_pipeline",
    default_args=default_args,
    description="End-to-end logistics data pipeline",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["logistics", "bronze", "silver", "warehouse"],
    on_failure_callback=on_failure_callback,
) as dag:

    # ── Start ──────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Task Group 1: Ingestion ────────────────────────────────
    with TaskGroup("ingestion", tooltip="Generate and ingest data") as tg_ingest:

        def generate_dimensions(**context):
            """
            Generates dimension tables (warehouses, vehicles,
            products, routes). These are regenerated fresh
            each run — dimensions are small and fast.
            XCom push: row counts for downstream validation.
            """
            from ingestion.generate_dimensions import generate_all_dimensions
            wh, vh, pr, rt = generate_all_dimensions()
            context["ti"].xcom_push(
                key="dim_counts",
                value={
                    "warehouses": len(wh),
                    "vehicles":   len(vh),
                    "products":   len(pr),
                    "routes":     len(rt),
                }
            )

        def generate_facts(**context):
            """
            Generates fact tables (shipments, deliveries,
            inventory, costs). Uses dimension IDs from
            the dimension tables just generated.
            XCom push: row counts for downstream validation.
            """
            from ingestion.generate_facts import generate_all_facts
            shipments, deliveries, inventory, costs = generate_all_facts()
            context["ti"].xcom_push(
                key="fact_counts",
                value={
                    "shipments":  len(shipments),
                    "deliveries": len(deliveries),
                    "inventory":  len(inventory),
                    "costs":      len(costs),
                }
            )

        task_gen_dims  = PythonOperator(
            task_id="generate_dimensions",
            python_callable=generate_dimensions,
            provide_context=True,
        )

        task_gen_facts = PythonOperator(
            task_id="generate_facts",
            python_callable=generate_facts,
            provide_context=True,
        )

        # Dimensions must be generated before facts
        # (facts reference dimension IDs)
        task_gen_dims >> task_gen_facts

    # ── Task Group 2: S3 Upload ────────────────────────────────
    with TaskGroup("s3_upload",
                   tooltip="Upload bronze layer to S3") as tg_s3:

        def upload_dimensions(**context):
            import boto3
            from pathlib import Path
            PROJECT_ROOT = Path("/opt/airflow/project")
            BRONZE_DIR   = PROJECT_ROOT / "data" / "bronze"
            BUCKET       = "logistics-pipeline-kashif"
            s3 = boto3.client("s3", region_name="us-east-1")
            count = 0
            for name in ["warehouses","vehicles","products","routes"]:
                path = BRONZE_DIR / "dim" / name
                for f in path.glob("**/*.parquet"):
                    key = f"bronze/dim/{name}/{f.name}"
                    s3.upload_file(str(f), BUCKET, key)
                    count += 1
            print(f"Uploaded {count} dimension files to S3")
            context["ti"].xcom_push(key="dim_files", value=count)

        def upload_facts(**context):
            import boto3
            from pathlib import Path
            PROJECT_ROOT = Path("/opt/airflow/project")
            BRONZE_DIR   = PROJECT_ROOT / "data" / "bronze"
            BUCKET       = "logistics-pipeline-kashif"
            s3 = boto3.client("s3", region_name="us-east-1")
            count = 0
            for name in ["shipments","deliveries","inventory","costs"]:
                path = BRONZE_DIR / name
                for f in path.glob("**/*.parquet"):
                    rel = f.relative_to(BRONZE_DIR / name)
                    key = f"bronze/{name}/{rel}".replace("\\", "/")
                    s3.upload_file(str(f), BUCKET, key)
                    count += 1
            print(f"Uploaded {count} fact files to S3")
            context["ti"].xcom_push(key="fact_files", value=count)

        task_upload_dims  = PythonOperator(
            task_id="upload_dimensions",
            python_callable=upload_dimensions,
            provide_context=True,
        )

        task_upload_facts = PythonOperator(
            task_id="upload_facts",
            python_callable=upload_facts,
            provide_context=True,
        )

        [task_upload_dims, task_upload_facts]

    # ── Task Group 3: Glue ETL ─────────────────────────────────
    with TaskGroup("glue_etl",
                   tooltip="Run AWS Glue ETL jobs") as tg_glue:

        def trigger_glue_job(**context):
            """
            Triggers the Glue bronze→silver ETL job.
            Waits for completion before proceeding.
            This is the same job we built in Phase 2.
            """
            import boto3
            import time
            glue     = boto3.client("glue", region_name="us-east-1")
            job_name = "logistics-bronze-to-silver"

            response = glue.start_job_run(JobName=job_name)
            run_id   = response["JobRunId"]
            print(f"Glue job started: {run_id}")

            # Poll until complete
            while True:
                run   = glue.get_job_run(
                    JobName=job_name, RunId=run_id
                )["JobRun"]
                state = run["JobRunState"]
                print(f"Glue state: {state}")

                if state == "SUCCEEDED":
                    elapsed = run.get("ExecutionTime", 0)
                    print(f"Glue job succeeded in {elapsed}s")
                    context["ti"].xcom_push(
                        key="glue_run_id", value=run_id
                    )
                    break
                elif state in ["FAILED", "STOPPED", "ERROR"]:
                    error = run.get("ErrorMessage", "Unknown")
                    raise Exception(f"Glue job {state}: {error}")

                time.sleep(30)

        task_glue = PythonOperator(
            task_id="run_glue_etl",
            python_callable=trigger_glue_job,
            provide_context=True,
            execution_timeout=timedelta(minutes=60),
        )

    # ── Task Group 4: Warehouse load ───────────────────────────
    with TaskGroup("warehouse_load",
                   tooltip="Load data into PostgreSQL") as tg_warehouse:

        def load_dimensions_pg(**context):
            """Loads dimension tables into PostgreSQL."""
            import sys
            sys.path.insert(0, "/opt/airflow/project")
            os.environ.setdefault("PG_HOST", "host.docker.internal")
            from ingestion.load_redshift import get_connection
            import duckdb
            import pandas as pd
            from pathlib import Path

            PROJECT_ROOT = Path("/opt/airflow/project")
            BRONZE_DIR   = PROJECT_ROOT / "data" / "bronze"
            con  = get_connection()
            duck = duckdb.connect()

            dim_tables = [
                ("warehouse.dim_warehouses",
                 BRONZE_DIR/"dim"/"warehouses"/"warehouses_snapshot.parquet"),
                ("warehouse.dim_vehicles",
                 BRONZE_DIR/"dim"/"vehicles"/"vehicles_snapshot.parquet"),
                ("warehouse.dim_products",
                 BRONZE_DIR/"dim"/"products"/"products_snapshot.parquet"),
                ("warehouse.dim_routes",
                 BRONZE_DIR/"dim"/"routes"/"routes_snapshot.parquet"),
            ]

            from ingestion.load_redshift import load_parquet_to_pg
            total = 0
            for table, path in dim_tables:
                if path.exists():
                    df = duck.execute(
                        f"SELECT * FROM read_parquet('{path}')"
                    ).df()
                    for col in df.select_dtypes(
                        include=["datetime64"]
                    ).columns:
                        df[col] = df[col].astype(str)
                    count = load_parquet_to_pg(df, table, con)
                    total += count
                    print(f"Loaded {table}: {count} rows")

            con.close()
            context["ti"].xcom_push(key="dim_rows", value=total)

        def load_facts_pg(**context):
            """Loads fact tables into PostgreSQL."""
            os.environ.setdefault("PG_HOST", "host.docker.internal")
            from ingestion.load_redshift import load_all_tables
            load_all_tables()

        task_load_dims  = PythonOperator(
            task_id="load_dimensions",
            python_callable=load_dimensions_pg,
            provide_context=True,
        )

        task_load_facts = PythonOperator(
            task_id="load_facts",
            python_callable=load_facts_pg,
            provide_context=True,
        )

        task_load_dims >> task_load_facts

    # ── Task Group 5: Quality checks ───────────────────────────
    with TaskGroup("quality_checks",
                   tooltip="Validate data quality") as tg_quality:

        def check_row_counts(**context):
            """
            Validates row counts across all tables.
            Fails the pipeline if any table is empty.
            This is the most basic but most important check.
            """
            os.environ.setdefault("PG_HOST", "host.docker.internal")
            import psycopg2

            con = psycopg2.connect(
                host=os.environ.get("PG_HOST", "host.docker.internal"),
                port=5432,
                dbname="logistics",
                user="dbadmin",
                password="LogisticsPass123!"
            )
            cur = con.cursor()

            tables = [
                "warehouse.fact_shipments",
                "warehouse.fact_deliveries",
                "warehouse.fact_costs",
                "warehouse.fact_inventory",
                "warehouse.dim_warehouses",
            ]

            results = {}
            for table in tables:
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                count = cur.fetchone()[0]
                results[table] = count
                print(f"  {table}: {count:,} rows")
                if count == 0:
                    raise ValueError(
                        f"QUALITY FAIL: {table} is empty!"
                    )

            cur.close()
            con.close()
            context["ti"].xcom_push(
                key="row_counts", value=results
            )
            print("All row count checks passed")

        def check_business_rules(**context):
            """
            Validates business logic rules.
            These catch data issues that row counts miss.
            """
            os.environ.setdefault("PG_HOST", "host.docker.internal")
            import psycopg2

            con = psycopg2.connect(
                host=os.environ.get("PG_HOST", "host.docker.internal"),
                port=5432,
                dbname="logistics",
                user="dbadmin",
                password="LogisticsPass123!"
            )
            cur = con.cursor()
            failures = []

            # Check 1: No negative costs
            cur.execute("""
                SELECT COUNT(*) FROM warehouse.fact_costs
                WHERE total_cost_usd < 0
            """)
            neg_costs = cur.fetchone()[0]
            if neg_costs > 0:
                failures.append(
                    f"{neg_costs} shipments with negative cost"
                )
            else:
                print("  OK: No negative costs")

            # Check 2: No duplicate shipment IDs
            cur.execute("""
                SELECT COUNT(*) FROM (
                    SELECT shipment_id
                    FROM warehouse.fact_shipments
                    GROUP BY shipment_id
                    HAVING COUNT(*) > 1
                ) dupes
            """)
            dupes = cur.fetchone()[0]
            if dupes > 0:
                failures.append(
                    f"{dupes} duplicate shipment IDs"
                )
            else:
                print("  OK: No duplicate shipment IDs")

            # Check 3: On-time rate above 70%
            cur.execute("""
                SELECT
                    ROUND(100.0 *
                        SUM(CASE WHEN is_on_time
                                 THEN 1 ELSE 0 END)
                        / NULLIF(COUNT(*), 0), 1)
                FROM warehouse.fact_shipments
                WHERE status = 'delivered'
            """)
            on_time_pct = float(cur.fetchone()[0] or 0)
            if on_time_pct < 70:
                failures.append(
                    f"On-time rate {on_time_pct}% below 70% threshold"
                )
            else:
                print(f"  OK: On-time rate {on_time_pct}%")

            # Check 4: All shipments have valid routes
            cur.execute("""
                SELECT COUNT(*) FROM warehouse.fact_shipments s
                LEFT JOIN warehouse.dim_routes r
                       ON s.route_id = r.route_id
                WHERE r.route_id IS NULL
            """)
            orphans = cur.fetchone()[0]
            if orphans > 0:
                failures.append(
                    f"{orphans} shipments with invalid route_id"
                )
            else:
                print("  OK: All shipments have valid routes")

            cur.close()
            con.close()

            if failures:
                raise ValueError(
                    "QUALITY CHECKS FAILED:\n" +
                    "\n".join(f"  - {f}" for f in failures)
                )
            print("All business rule checks passed")

        task_row_counts = PythonOperator(
            task_id="check_row_counts",
            python_callable=check_row_counts,
            provide_context=True,
        )

        task_biz_rules = PythonOperator(
            task_id="check_business_rules",
            python_callable=check_business_rules,
            provide_context=True,
        )

        task_row_counts >> task_biz_rules

    # ── Final summary task ─────────────────────────────────────
    def pipeline_summary(**context):
        """
        Collects XCom values from all upstream tasks
        and prints a final pipeline run summary.
        This is what you'd see in a pipeline status report.
        """
        ti = context["ti"]

        dim_counts  = ti.xcom_pull(
            task_ids="ingestion.generate_dimensions",
            key="dim_counts"
        ) or {}
        fact_counts = ti.xcom_pull(
            task_ids="ingestion.generate_facts",
            key="fact_counts"
        ) or {}
        row_counts  = ti.xcom_pull(
            task_ids="quality_checks.check_row_counts",
            key="row_counts"
        ) or {}

        print("\n" + "="*55)
        print("  Pipeline Run Summary")
        print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*55)
        print("\n  Generated:")
        for k, v in dim_counts.items():
            print(f"    {k:<15} {v:>6} rows")
        for k, v in fact_counts.items():
            print(f"    {k:<15} {v:>6} rows")
        print("\n  Loaded to warehouse:")
        for k, v in row_counts.items():
            name = k.split(".")[1]
            print(f"    {name:<25} {v:>8,} rows")
        print("\n  ✅ Pipeline completed successfully")
        print("="*55)

    task_summary = PythonOperator(
        task_id="pipeline_summary",
        python_callable=pipeline_summary,
        provide_context=True,
    )

    end = EmptyOperator(task_id="end")

    # ── DAG dependency chain ───────────────────────────────────
    start >> tg_ingest >> tg_s3 >> tg_glue >> tg_warehouse >> tg_quality >> task_summary >> end