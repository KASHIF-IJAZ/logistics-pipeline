"""
AWS Glue ETL Job: Bronze → Silver transformation.

This script runs on AWS Glue's managed PySpark cluster.
The same DynamicFrame/DataFrame operations you write here
run on a cluster of 2, 10, or 100 servers — Glue decides.

Key difference from local PySpark:
- Use GlueContext instead of SparkContext
- Use DynamicFrame for reading from Glue catalog
- Use DataFrame for transformations (familiar pandas-like API)
- Write back as DynamicFrame to S3 or Redshift
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime

# ── Glue job initialization ────────────────────────────────────
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc   = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job   = Job(glueContext)
job.init(args["JOB_NAME"], args)

GLUE_DB    = "logistics_bronze"
BUCKET     = "logistics-pipeline-kashif"
SILVER_PATH = f"s3://{BUCKET}/silver/"

# ── Helper: read from Glue catalog ────────────────────────────
def read_catalog(table_name):
    """
    GlueContext.create_dynamic_frame.from_catalog reads directly
    from the Glue Data Catalog — no S3 path needed.
    The catalog tells Glue where the data lives.
    """
    return glueContext.create_dynamic_frame.from_catalog(
        database=GLUE_DB,
        table_name=table_name
    ).toDF()

# ── Helper: write to S3 silver ─────────────────────────────────
def write_silver(df, name):
    """
    Converts DataFrame back to DynamicFrame and writes to S3.
    coalesce(1) writes a single Parquet file per partition.
    In production you would remove this for parallelism.
    """
    from awsglue.dynamicframe import DynamicFrame
    dyf = DynamicFrame.fromDF(df, glueContext, name)
    glueContext.write_dynamic_frame.from_options(
        frame=dyf,
        connection_type="s3",
        connection_options={
            "path": f"{SILVER_PATH}{name}/",
            "partitionKeys": [],
        },
        format="parquet",
        format_options={"compression": "snappy"},
    )
    print(f"Written silver/{name}: {df.count()} rows")

# ── Transform 1: Silver shipments ─────────────────────────────
def transform_shipments():
    df = read_catalog("fact_shipments")

    # Deduplicate
    window = Window.partitionBy("shipment_id").orderBy(
        F.desc("ingested_at")
    )
    df = (df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # Cast types
    df = (df
        .withColumn("created_at",
                    F.to_timestamp("created_at"))
        .withColumn("sla_date",
                    F.to_timestamp("sla_date"))
        .withColumn("actual_delivery_date",
                    F.to_timestamp("actual_delivery_date"))
        .withColumn("total_weight_kg",
                    F.col("total_weight_kg").cast("double"))
        .withColumn("total_value_usd",
                    F.col("total_value_usd").cast("double"))
        .withColumn("num_items",
                    F.col("num_items").cast("integer"))
        .withColumn("transit_days_actual",
                    F.col("transit_days_actual").cast("integer"))
        .withColumn("transit_days_sla",
                    F.col("transit_days_sla").cast("integer"))
    )

    # Derived columns
    df = (df
        .withColumn("ship_year",
                    F.year("created_at"))
        .withColumn("ship_month",
                    F.month("created_at"))
        .withColumn("ship_week",
                    F.weekofyear("created_at"))
        .withColumn("ship_day_of_week",
                    F.dayofweek("created_at"))
        .withColumn("is_late",
                    F.when(
                        F.col("actual_delivery_date").isNotNull(),
                        F.col("actual_delivery_date") > F.col("sla_date")
                    ).otherwise(F.lit(None)))
        .withColumn("delay_days",
                    F.when(
                        F.col("actual_delivery_date").isNotNull(),
                        F.datediff(
                            F.col("actual_delivery_date"),
                            F.col("sla_date")
                        )
                    ).otherwise(F.lit(None)))
        .withColumn("dq_flag",
                    F.when(
                        F.col("total_weight_kg") <= 0,
                        F.lit("anomaly: zero weight")
                    ).when(
                        F.col("total_value_usd") <= 0,
                        F.lit("anomaly: zero value")
                    ).otherwise(F.lit("ok")))
        .withColumn("transformed_at",
                    F.current_timestamp())
    )

    # Filter nulls in critical columns
    df = df.filter(
        F.col("shipment_id").isNotNull() &
        F.col("route_id").isNotNull() &
        F.col("vehicle_id").isNotNull()
    )

    write_silver(df, "shipments")
    return df

# ── Transform 2: Silver deliveries ────────────────────────────
def transform_deliveries():
    df = read_catalog("fact_deliveries")

    window = Window.partitionBy("delivery_id").orderBy(
        F.desc("ingested_at")
    )
    df = (df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("attempted_at",
                    F.to_timestamp("attempted_at"))
        .withColumn("is_success",
                    F.col("status") == "success")
        .withColumn("attempt_hour",
                    F.hour("attempted_at"))
        .withColumn("transformed_at",
                    F.current_timestamp())
        .filter(F.col("delivery_id").isNotNull())
    )

    write_silver(df, "deliveries")
    return df

# ── Transform 3: Silver costs ──────────────────────────────────
def transform_costs():
    df = read_catalog("fact_costs")

    df = (df
        .withColumn("total_cost_usd",
                    F.col("total_cost_usd").cast("double"))
        .withColumn("base_cost_usd",
                    F.col("base_cost_usd").cast("double"))
        .withColumn("cost_per_kg_usd",
                    F.col("cost_per_kg_usd").cast("double"))
        .withColumn("billed_at",
                    F.to_timestamp("billed_at"))
        .withColumn("transformed_at",
                    F.current_timestamp())
        .filter(
            F.col("cost_id").isNotNull() &
            (F.col("total_cost_usd") > 0)
        )
    )

    write_silver(df, "costs")
    return df

# ── Transform 4: Silver warehouses ────────────────────────────
def transform_warehouses():
    df = read_catalog("dim_warehouses")

    df = (df
        .withColumn("capacity_pallets",
                    F.col("capacity_pallets").cast("integer"))
        .withColumn("operating_cost_usd_day",
                    F.col("operating_cost_usd_day").cast("double"))
        .withColumn("sla_hours",
                    F.col("sla_hours").cast("integer"))
        .withColumn("latitude",
                    F.col("latitude").cast("double"))
        .withColumn("longitude",
                    F.col("longitude").cast("double"))
        .withColumn("transformed_at",
                    F.current_timestamp())
        .filter(F.col("warehouse_id").isNotNull())
    )

    write_silver(df, "warehouses")
    return df

# ── Run all transforms ─────────────────────────────────────────
print("Starting Bronze → Silver transformation...")

transform_shipments()
transform_deliveries()
transform_costs()
transform_warehouses()

job.commit()
print("Glue ETL job complete")