import json
import boto3
from botocore.exceptions import ClientError

# ==== EDIT THESE VALUES ====
AWS_REGION = "us-west-2"

# Glue Data Catalog DB (for RDS tables + final output table)
GLUE_CATALOG_DB = "retail_rds_db"

# Existing Glue Connection that reaches RDS (already created in console or IaC)
# This connection must point to your RDS and be in the right VPC/subnets/SGs.
GLUE_CONNECTION_NAME = "rds-mysql-connection"

# RDS database/schema name containing your tables
RDS_DATABASE = "retaildb"

# The RDS tables to crawl (must exist)
RDS_TABLES = ["customers", "products", "sales"]

# Crawler name
CRAWLER_NAME = "retail_rds_crawler"

# S3 path to store ETL outputs (Parquet)
OUTPUT_S3_PATH = "s3://glueworkshopsalesperformance/retail/curated/sales_performance/"

# S3 path where you will upload the ETL script file (next section)
ETL_SCRIPT_S3_PATH = "s3://glueworkshopsalesperformance/jobs/etl_join_transform.py"

# Glue Job settings
JOB_NAME = "retail_join_transform_job"
JOB_ROLE_ARN = "arn:aws:iam::969744962271:role/AWSCANSOLE-GlueServiceRole"  # must have Glue + S3 perms
# ===========================

glue = boto3.client("glue", region_name=AWS_REGION)

def ensure_database():
    try:
        glue.get_database(Name=GLUE_CATALOG_DB)
        print(f"Database exists: {GLUE_CATALOG_DB}")
    except ClientError:
        glue.create_database(DatabaseInput={"Name": GLUE_CATALOG_DB})
        print(f"Created database: {GLUE_CATALOG_DB}")

def ensure_crawler():
    # Build JDBC path patterns for each table in RDS schema
    jdbc_targets = [{
        "ConnectionName": GLUE_CONNECTION_NAME,
        "Path": f"{RDS_DATABASE}/{tbl}",
        "Exclusions": []
    } for tbl in RDS_TABLES]

    try:
        glue.get_crawler(Name=CRAWLER_NAME)
        print(f"Crawler exists: {CRAWLER_NAME}")
        # Optional: update crawler to keep targets in sync
        glue.update_crawler(
            Name=CRAWLER_NAME,
            Role=JOB_ROLE_ARN,  # Glue crawler also needs a role; same role is fine if it has permissions
            DatabaseName=GLUE_CATALOG_DB,
            Targets={"JdbcTargets": jdbc_targets},
        )
        print("Crawler updated.")
    except ClientError:
        glue.create_crawler(
            Name=CRAWLER_NAME,
            Role=JOB_ROLE_ARN,
            DatabaseName=GLUE_CATALOG_DB,
            Targets={"JdbcTargets": jdbc_targets},
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG"
            }
        )
        print(f"Created crawler: {CRAWLER_NAME}")

def ensure_job():
    # Default Spark (Glue) job arguments
    default_args = {
        "--enable-continuous-cloudwatch-log": "true",
        "--enable-metrics": "",
        "--job-language": "python",
        "--enable-glue-datacatalog": "",
        "--additional-python-modules": "pydeequ==1.0.1"  # optional; remove if not wanted
    }

    # Try to create; if exists, update
    try:
        glue.get_job(JobName=JOB_NAME)
        print(f"Job exists: {JOB_NAME}")
        glue.update_job(
            JobName=JOB_NAME,
            JobUpdate={
                "Role": JOB_ROLE_ARN,
                "Command": {
                    "Name": "glueetl",
                    "ScriptLocation": ETL_SCRIPT_S3_PATH,
                    "PythonVersion": "3"
                },
                "DefaultArguments": default_args,
                "GlueVersion": "4.0",
                "ExecutionProperty": {"MaxConcurrentRuns": 1},
                "Timeout": 30,
                "NumberOfWorkers": 10,
                "WorkerType": "G.1X",
            }
        )
        print("Job updated.")
    except ClientError:
        glue.create_job(
            Name=JOB_NAME,
            Role=JOB_ROLE_ARN,
            Command={
                "Name": "glueetl",
                "ScriptLocation": ETL_SCRIPT_S3_PATH,
                "PythonVersion": "3"
            },
            DefaultArguments=default_args,
            GlueVersion="4.0",
            ExecutionProperty={"MaxConcurrentRuns": 1},
            Timeout=30,
            NumberOfWorkers=10,
            WorkerType="G.1X",
            Description="Join customers/products/sales from RDS; redact PII; aggregate performance by region/category; write to S3 and catalog"
        )
        print(f"Created job: {JOB_NAME}")

if __name__ == "__main__":
    ensure_database()
    ensure_crawler()
    ensure_job()
    print("\nNext steps:")
    print(f"1) Start the crawler once to catalog RDS tables: aws glue start-crawler --name {CRAWLER_NAME}")
    print(f"2) Upload etl_join_transform.py to: {ETL_SCRIPT_S3_PATH}")
    print(f"3) Run the job: aws glue start-job-run --job-name {JOB_NAME} --arguments '{{\"--OUTPUT_S3_PATH\":\"{OUTPUT_S3_PATH}\", \"--CATALOG_DB\":\"{GLUE_CATALOG_DB}\"}}'")
