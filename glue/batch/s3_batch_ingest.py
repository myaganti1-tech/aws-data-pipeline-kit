"""
AWS Glue Job: S3 Batch Ingestion
---------------------------------
Ingests flat files (CSV, JSON, Parquet) from an S3 landing zone into a
target table in Snowflake or Redshift. Handles schema detection, type
casting, and partitioning.

Job Parameters (set in Glue console or via boto3):
  --SOURCE_BUCKET       S3 bucket name (e.g. my-data-lake)
  --SOURCE_PREFIX       S3 key prefix (e.g. landing/orders/)
  --FILE_FORMAT         csv | json | parquet
  --TARGET_TABLE        Target table name (e.g. raw.orders)
  --GLUE_DATABASE       AWS Glue Catalog database name
  --GLUE_TABLE          AWS Glue Catalog table name
  --PARTITION_COL       Column to partition on (e.g. event_date)
  --SECRET_NAME         AWS Secrets Manager secret for DB credentials
  --JOB_NAME            Glue job name (passed automatically)
"""

import sys
import boto3
import json
import logging
from datetime import datetime

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_secret(secret_name, region="us-east-1"):
    client = boto3.client("secretsmanager", region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])


def read_source(glue_context, bucket, prefix, file_format):
    s3_path = f"s3://{bucket}/{prefix}"
    logger.info(f"Reading {file_format} files from {s3_path}")

    spark = glue_context.spark_session

    if file_format == "csv":
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(s3_path)
    elif file_format == "json":
        df = spark.read.json(s3_path)
    elif file_format == "parquet":
        df = spark.read.parquet(s3_path)
    else:
        raise ValueError(f"Unsupported file format: {file_format}")

    logger.info(f"Read {df.count()} records with schema: {df.schema.simpleString()}")
    return df


def add_metadata_columns(df, job_name):
    return df.withColumn("_loaded_at", F.current_timestamp()) \
             .withColumn("_glue_job_name", F.lit(job_name)) \
             .withColumn("_source_file", F.input_file_name())


def validate_record_count(df, min_count=1):
    count = df.count()
    if count < min_count:
        raise ValueError(f"Record count {count} is below minimum threshold {min_count}")
    logger.info(f"Record count validation passed: {count} records")
    return count


def write_to_catalog(df, glue_context, database, table, partition_col=None):
    logger.info(f"Writing to Glue Catalog: {database}.{table}")

    sink_options = {
        "database": database,
        "tableName": table,
        "enableUpdateCatalog": True,
    }

    if partition_col and partition_col in df.columns:
        sink_options["partitionKeys"] = [partition_col]

    dynamic_frame = DynamicFrame.fromDF(df, glue_context, "output")
    glue_context.write_dynamic_frame.from_catalog(
        frame=dynamic_frame,
        **sink_options
    )
    logger.info("Write to Glue Catalog complete")


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "SOURCE_BUCKET",
        "SOURCE_PREFIX",
        "FILE_FORMAT",
        "TARGET_TABLE",
        "GLUE_DATABASE",
        "GLUE_TABLE",
        "PARTITION_COL",
        "SECRET_NAME",
    ])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    try:
        # Read source data
        df = read_source(
            glue_context,
            args["SOURCE_BUCKET"],
            args["SOURCE_PREFIX"],
            args["FILE_FORMAT"]
        )

        # Add metadata
        df = add_metadata_columns(df, args["JOB_NAME"])

        # Validate record count
        validate_record_count(df, min_count=1)

        # Write to Glue Catalog
        write_to_catalog(
            df,
            glue_context,
            args["GLUE_DATABASE"],
            args["GLUE_TABLE"],
            args.get("PARTITION_COL")
        )

        logger.info(f"Batch ingestion complete for {args['TARGET_TABLE']}")

    except Exception as e:
        logger.error(f"Glue job failed: {str(e)}")
        raise

    job.commit()


if __name__ == "__main__":
    main()
