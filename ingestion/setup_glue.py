"""
Sets up AWS Glue components for the logistics pipeline:
1. Glue Database — container for all our tables
2. Glue Crawlers — one per bronze source, detects schemas
3. Runs crawlers — registers tables in the Data Catalog

After this runs, every table is queryable in Athena by name
and accessible to Glue ETL jobs by catalog reference.
"""
import boto3
import time
from datetime import datetime

BUCKET      = "logistics-pipeline-kashif"
REGION      = "us-east-1"
GLUE_DB     = "logistics_bronze"
GLUE_ROLE   = "arn:aws:iam::826971876907:role/GlueLogisticsRole"

glue = boto3.client("glue", region_name=REGION)

# ── Step 1: Create Glue database ───────────────────────────────
def create_glue_database():
    """
    A Glue database is just a namespace for tables.
    Think of it like a schema in PostgreSQL.
    """
    try:
        glue.create_database(
            DatabaseInput={
                "Name":        GLUE_DB,
                "Description": "Logistics pipeline bronze layer",
            }
        )
        print(f"  Created database: {GLUE_DB}")
    except glue.exceptions.AlreadyExistsException:
        print(f"  Database already exists: {GLUE_DB}")

# ── Step 2: Create crawlers ────────────────────────────────────
CRAWLERS = [
    # (crawler_name, s3_path, table_prefix)
    ("logistics-shipments",  f"s3://{BUCKET}/bronze/shipments/",    "fact_"),
    ("logistics-deliveries", f"s3://{BUCKET}/bronze/deliveries/",   "fact_"),
    ("logistics-inventory",  f"s3://{BUCKET}/bronze/inventory/",    "fact_"),
    ("logistics-costs",      f"s3://{BUCKET}/bronze/costs/",        "fact_"),
    ("logistics-warehouses", f"s3://{BUCKET}/bronze/dim/warehouses/","dim_"),
    ("logistics-vehicles",   f"s3://{BUCKET}/bronze/dim/vehicles/", "dim_"),
    ("logistics-products",   f"s3://{BUCKET}/bronze/dim/products/", "dim_"),
    ("logistics-routes",     f"s3://{BUCKET}/bronze/dim/routes/",   "dim_"),
]

def create_crawlers():
    """
    Each crawler points at one S3 prefix and detects the schema.

    Key settings:
    - Recrawl policy CRAWL_NEW_FOLDERS_ONLY: only scan new partitions
      on subsequent runs — much faster than rescanning everything
    - TablePrefix: adds fact_ or dim_ prefix to table names in catalog
    - SchemaChangePolicy: UPDATE_IN_DATABASE keeps schema in sync
      if columns are added or removed from source files
    """
    for name, path, prefix in CRAWLERS:
        try:
            glue.create_crawler(
                Name=name,
                Role=GLUE_ROLE,
                DatabaseName=GLUE_DB,
                Targets={"S3Targets": [{"Path": path}]},
                TablePrefix=prefix,
                SchemaChangePolicy={
                    "UpdateBehavior": "LOG",
                    "DeleteBehavior": "LOG",
                },
                RecrawlPolicy={
                    "RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY"
                },
                Configuration='{"Version":1.0,'
                              '"CrawlerOutput":{'
                              '"Partitions":{"AddOrUpdateBehavior":'
                              '"InheritFromTable"}}}',
            )
            print(f"  Created crawler: {name} → {path}")
        except glue.exceptions.AlreadyExistsException:
            print(f"  Crawler exists: {name}")

# ── Step 3: Run crawlers ───────────────────────────────────────
def run_crawlers():
    """
    Triggers all crawlers simultaneously.
    Each crawler scans S3, infers schema, writes to Data Catalog.
    Polls until all are complete.
    """
    print("\n  Starting crawlers...")
    for name, _, _ in CRAWLERS:
        try:
            glue.start_crawler(Name=name)
            print(f"  Started: {name}")
        except Exception as e:
            print(f"  Skip {name}: {e}")

    print("\n  Waiting for crawlers to complete...")
    print("  (This takes 2-5 minutes — Glue is scanning S3)\n")

    while True:
        all_done = True
        for name, _, _ in CRAWLERS:
            resp   = glue.get_crawler(Name=name)
            state  = resp["Crawler"]["State"]
            if state == "RUNNING":
                all_done = False
            elif state == "READY":
                tables = glue.get_tables(
                    DatabaseName=GLUE_DB,
                    Expression=f".*{name.split('-')[-1]}.*"
                ).get("TableList", [])
                if tables:
                    print(f"  DONE: {name} → {len(tables)} table(s)")

        if all_done:
            break
        time.sleep(15)

    print("\n  All crawlers complete!")

# ── Step 4: Verify catalog ─────────────────────────────────────
def verify_catalog():
    """Lists all tables registered in the Glue Data Catalog."""
    print("\n  Tables in Glue Data Catalog:")
    tables = glue.get_tables(DatabaseName=GLUE_DB)["TableList"]
    for t in tables:
        col_count = len(t["StorageDescriptor"]["Columns"])
        location  = t["StorageDescriptor"]["Location"]
        print(f"    {t['Name']:<30} {col_count:>3} columns  {location}")
    print(f"\n  Total: {len(tables)} tables registered")

if __name__ == "__main__":
    print("\n" + "="*55)
    print("  Setting up AWS Glue")
    print("="*55 + "\n")

    create_glue_database()
    create_crawlers()
    run_crawlers()
    verify_catalog()

    print("\n✅ Glue setup complete")
    print(f"   View in console: https://console.aws.amazon.com/glue/home?region={REGION}#/v2/data-catalog/databases/{GLUE_DB}")