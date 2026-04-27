"""
Deploys the Glue ETL script to S3 and creates the Glue job.
Then triggers the job and monitors it until completion.
"""
import boto3
import time
from pathlib import Path

BUCKET    = "logistics-pipeline-kashif"
REGION    = "us-east-1"
GLUE_ROLE = "arn:aws:iam::826971876907:role/GlueLogisticsRole"
JOB_NAME  = "logistics-bronze-to-silver"

glue = boto3.client("glue", region_name=REGION)
s3   = boto3.client("s3",   region_name=REGION)

def upload_job_script():
    """Upload the ETL script to S3 — Glue reads it from there."""
    script_path = Path(__file__).parent / "glue_jobs" / "bronze_to_silver.py"
    s3_key      = "glue-scripts/bronze_to_silver.py"

    s3.upload_file(str(script_path), BUCKET, s3_key)
    s3_uri = f"s3://{BUCKET}/{s3_key}"
    print(f"  Script uploaded: {s3_uri}")
    return s3_uri

def create_glue_job(script_uri: str):
    """
    Creates the Glue job definition.

    GlueVersion 4.0 = Spark 3.3 + Python 3.10
    NumberOfWorkers 2 = smallest configuration (cheapest)
    WorkerType G.1X = 4 vCPU, 16GB RAM per worker
    Timeout 60 = kill job after 60 minutes (cost protection)
    """
    try:
        glue.delete_job(JobName=JOB_NAME)
    except Exception:
        pass

    glue.create_job(
        Name=JOB_NAME,
        Role=GLUE_ROLE,
        Command={
            "Name":           "glueetl",
            "ScriptLocation": script_uri,
            "PythonVersion":  "3",
        },
        DefaultArguments={
            "--job-language":              "python",
            "--enable-job-insights":       "true",
            "--enable-auto-scaling":       "false",
            "--enable-continuous-cloudwatch-log": "true",
        },
        GlueVersion="4.0",
        NumberOfWorkers=2,
        WorkerType="G.1X",
        Timeout=60,
        Description="Logistics pipeline: bronze to silver transformation",
    )
    print(f"  Glue job created: {JOB_NAME}")

def run_and_monitor():
    """Triggers the job and polls until complete."""
    print("\n  Starting Glue job...")
    response = glue.start_job_run(JobName=JOB_NAME)
    run_id   = response["JobRunId"]
    print(f"  Job run ID: {run_id}")
    print("  Monitoring (checks every 30 seconds)...\n")

    while True:
        run = glue.get_job_run(
            JobName=JOB_NAME, RunId=run_id
        )["JobRun"]
        state     = run["JobRunState"]
        elapsed   = run.get("ExecutionTime", 0)
        print(f"  State: {state:<12} Elapsed: {elapsed}s")

        if state in ["SUCCEEDED", "FAILED", "STOPPED", "ERROR"]:
            break
        time.sleep(30)

    if state == "SUCCEEDED":
        print("\n  ✅ Glue job SUCCEEDED")
        print(f"  Duration: {elapsed} seconds")
        print(f"  Silver data at: s3://{BUCKET}/silver/")
    else:
        error = run.get("ErrorMessage", "Unknown error")
        print(f"\n  ❌ Glue job {state}: {error}")

if __name__ == "__main__":
    print("\n" + "="*55)
    print("  Deploying AWS Glue ETL Job")
    print("="*55 + "\n")

    script_uri = upload_job_script()
    create_glue_job(script_uri)
    run_and_monitor()