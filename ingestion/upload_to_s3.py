"""
Uploads local bronze layer to AWS S3.
This is the foundation for all Glue and Redshift operations.
Everything in AWS reads from S3 — it is the single source of truth.
"""
import boto3
import os
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).parent.parent
BRONZE_DIR   = PROJECT_ROOT / "data" / "bronze"
BUCKET       = "logistics-pipeline-kashif"
REGION       = "us-east-1"

s3 = boto3.client("s3", region_name=REGION)

def upload_folder(local_path: Path, s3_prefix: str) -> int:
    """Upload only Parquet files — Glue reads Parquet natively."""
    files = [f for f in local_path.glob("**/*")
             if f.is_file() and f.suffix == ".parquet"]
    for f in files:
        key = f"{s3_prefix}/{f.relative_to(local_path)}".replace("\\", "/")
        s3.upload_file(str(f), BUCKET, key)
        print(f"    uploaded: s3://{BUCKET}/{key}")
    return len(files)

def upload_bronze():
    print("\n" + "="*55)
    print(f"  Uploading Bronze Layer to S3")
    print(f"  Bucket: s3://{BUCKET}")
    print("="*55)

    total = 0

    # Upload dimension tables
    for name in ["warehouses", "vehicles", "products", "routes"]:
        path = BRONZE_DIR / "dim" / name
        if path.exists():
            print(f"\n  Uploading dim/{name}...")
            total += upload_folder(path, f"bronze/dim/{name}")

    # Upload fact tables
    for name in ["shipments", "deliveries", "inventory", "costs"]:
        path = BRONZE_DIR / name
        if path.exists():
            print(f"\n  Uploading {name}...")
            total += upload_folder(path, f"bronze/{name}")

    print(f"\n  Total files uploaded: {total}")
    print(f"  ✅ Bronze layer on S3")

def verify_s3():
    print("\n  Verifying S3 contents...")
    response = s3.list_objects_v2(
        Bucket=BUCKET, Prefix="bronze/"
    )
    objects = response.get("Contents", [])
    print(f"  Files in S3: {len(objects)}")
    for obj in objects[:8]:
        print(f"    {obj['Key']}")
    if len(objects) > 8:
        print(f"    ... and {len(objects)-8} more")

if __name__ == "__main__":
    upload_bronze()
    verify_s3()
    print("\n✅ Upload complete")