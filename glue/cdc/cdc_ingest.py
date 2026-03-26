"""
AWS Glue Job: CDC Ingestion
-----------------------------
Processes Change Data Capture output from AWS DMS and applies
row level changes (INSERT, UPDATE, DELETE) to the target table
using a merge/upsert pattern.

Job Parameters:
  --CDC_BUCKET          S3 bucket containing DMS CDC output
  --CDC_PREFIX          S3 key prefix for CDC files (e.g. dms/orders/)
  --TARGET_DATABASE     Glue Catalog database
  --TARGET_TABLE        Glue Catalog table name
  --PRIMARY_KEY         Comma separated primary key columns (e.g. order_id)
  --WATERMARK_TABLE     DynamoDB table to store last processed timestamp
  --JOB_NAME            Glue job name
"""

import sys
import boto3
import json
import logging
from datetime import datetime, timezone

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# DMS CDC operation column
CDC_OP_COL = "Op"


def get_last_watermark(dynamodb_table, job_name, region="us-east-1"):
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(dynamodb_table)
    response = table.get_item(Key={"job_name": job_name})
    item = response.get("Item", {})
    return item.get("last_processed_at", "1970-01-01T00:00:00")


def update_watermark(dynamodb_table, job_name, timestamp, region="us-east-1"):
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(dynamodb_table)
    table.put_item(Item={
        "job_name": job_name,
        "last_processed_at": timestamp,
        "updated_at": datetime.now(timezone.utc).isoformat()
    })
    logger.info(f"Watermark updated to {timestamp}")


def read_cdc_files(glue_context, bucket, prefix, last_watermark):
    s3_path = f"s3://{bucket}/{prefix}"
    spark = glue_context.spark_session

    df = spark.read.parquet(s3_path)

    # Filter to only new files since last watermark
    if "_timestamp" in df.columns:
        df = df.filter(F.col("_timestamp") > last_watermark)

    logger.info(f"CDC records to process: {df.count()}")
    return df


def apply_cdc_operations(df, primary_key_cols):
    """
    Apply INSERT, UPDATE, DELETE operations from DMS CDC output.
    For each primary key, keep only the latest operation.
    """
    pk_list = [c.strip() for c in primary_key_cols.split(",")]

    # Rank rows by timestamp per primary key, keep latest
    window = Window.partitionBy(*pk_list).orderBy(F.col("_timestamp").desc())
    df_ranked = df.withColumn("_rank", F.row_number().over(window)) \
                  .filter(F.col("_rank") == 1) \
                  .drop("_rank")

    # Split by operation type
    inserts_updates = df_ranked.filter(F.col(CDC_OP_COL).isin(["I", "U"]))
    deletes = df_ranked.filter(F.col(CDC_OP_COL) == "D")

    logger.info(f"Inserts/Updates: {inserts_updates.count()}, Deletes: {deletes.count()}")
    return inserts_updates, deletes


def write_cdc_output(inserts_updates, deletes, glue_context, database, table):
    if inserts_updates.count() > 0:
        upsert_frame = DynamicFrame.fromDF(
            inserts_updates.drop(CDC_OP_COL),
            glue_context,
            "upserts"
        )
        glue_context.write_dynamic_frame.from_catalog(
            frame=upsert_frame,
            database=database,
            table_name=table,
            additional_options={"enableUpdateCatalog": True}
        )
        logger.info("Upserts written to catalog")

    if deletes.count() > 0:
        # Write deletes to a separate _deletes table for audit trail
        delete_frame = DynamicFrame.fromDF(
            deletes.withColumn("_deleted_at", F.current_timestamp()),
            glue_context,
            "deletes"
        )
        glue_context.write_dynamic_frame.from_catalog(
            frame=delete_frame,
            database=database,
            table_name=f"{table}_deletes",
            additional_options={"enableUpdateCatalog": True}
        )
        logger.info("Deletes written to audit table")


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "CDC_BUCKET",
        "CDC_PREFIX",
        "TARGET_DATABASE",
        "TARGET_TABLE",
        "PRIMARY_KEY",
        "WATERMARK_TABLE",
    ])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    try:
        last_watermark = get_last_watermark(args["WATERMARK_TABLE"], args["JOB_NAME"])
        logger.info(f"Processing CDC from watermark: {last_watermark}")

        df = read_cdc_files(glue_context, args["CDC_BUCKET"], args["CDC_PREFIX"], last_watermark)

        if df.count() == 0:
            logger.info("No new CDC records to process")
            job.commit()
            return

        inserts_updates, deletes = apply_cdc_operations(df, args["PRIMARY_KEY"])

        write_cdc_output(
            inserts_updates,
            deletes,
            glue_context,
            args["TARGET_DATABASE"],
            args["TARGET_TABLE"]
        )

        new_watermark = datetime.now(timezone.utc).isoformat()
        update_watermark(args["WATERMARK_TABLE"], args["JOB_NAME"], new_watermark)

        logger.info("CDC ingestion complete")

    except Exception as e:
        logger.error(f"CDC job failed: {str(e)}")
        raise

    job.commit()


if __name__ == "__main__":
    main()
