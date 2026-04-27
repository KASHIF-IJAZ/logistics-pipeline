import boto3
import time

BUCKET  = "logistics-pipeline-kashif"
REGION  = "us-east-1"
GLUE_DB = "logistics_silver"
ROLE    = "arn:aws:iam::826971876907:role/GlueLogisticsRole"

glue = boto3.client("glue", region_name=REGION)

# Create silver database
try:
    glue.create_database(DatabaseInput={
        "Name": GLUE_DB,
        "Description": "Logistics pipeline silver layer"
    })
    print(f"Created database: {GLUE_DB}")
except glue.exceptions.AlreadyExistsException:
    print(f"Database exists: {GLUE_DB}")

# Silver tables to crawl
silver_tables = [
    "shipments", "deliveries", "costs", "warehouses"
]

# Create crawlers for silver
for name in silver_tables:
    try:
        glue.create_crawler(
            Name=f"logistics-silver-{name}",
            Role=ROLE,
            DatabaseName=GLUE_DB,
            Targets={"S3Targets": [{
                "Path": f"s3://{BUCKET}/silver/{name}/"
            }]},
            TablePrefix="silver_",
            SchemaChangePolicy={
                "UpdateBehavior": "LOG",
                "DeleteBehavior": "LOG",
            },
        )
        print(f"  Created crawler: logistics-silver-{name}")
    except glue.exceptions.AlreadyExistsException:
        print(f"  Exists: logistics-silver-{name}")

# Run crawlers
print("\nStarting silver crawlers...")
for name in silver_tables:
    try:
        glue.start_crawler(Name=f"logistics-silver-{name}")
        print(f"  Started: logistics-silver-{name}")
    except Exception as e:
        print(f"  Skip: {e}")

print("\nWaiting for crawlers...")
while True:
    all_done = True
    for name in silver_tables:
        state = glue.get_crawler(
            Name=f"logistics-silver-{name}"
        )["Crawler"]["State"]
        print(f"  logistics-silver-{name}: {state}")
        if state == "RUNNING":
            all_done = False
    if all_done:
        break
    print("  --- waiting 20s ---\n")
    time.sleep(20)

# Show tables
tables = glue.get_tables(DatabaseName=GLUE_DB)["TableList"]
print(f"\nSilver tables created: {len(tables)}")
for t in tables:
    print(f"  {t['Name']}")