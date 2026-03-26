"""
AWS Glue Job: REST API Ingestion
----------------------------------
Pulls data from a paginated REST API and loads it to S3 as Parquet.
Handles pagination, rate limiting, retry logic, and secure credential
storage via AWS Secrets Manager.

Job Parameters:
  --API_SECRET_NAME     AWS Secrets Manager secret containing API credentials
  --API_BASE_URL        Base URL of the REST API (e.g. https://api.example.com)
  --API_ENDPOINT        Endpoint path (e.g. /v1/events)
  --PAGE_SIZE           Number of records per page (default 100)
  --TARGET_BUCKET       S3 bucket to write Parquet output
  --TARGET_PREFIX       S3 key prefix (e.g. raw/api/events/)
  --JOB_NAME            Glue job name
"""

import sys
import boto3
import json
import time
import logging
import requests
from datetime import datetime, timezone
from typing import Generator, Dict, Any

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 2
RATE_LIMIT_SLEEP_SECONDS = 1


def get_api_credentials(secret_name, region="us-east-1"):
    client = boto3.client("secretsmanager", region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])


def build_headers(credentials):
    auth_type = credentials.get("auth_type", "bearer").lower()

    if auth_type == "bearer":
        return {"Authorization": f"Bearer {credentials['token']}",
                "Content-Type": "application/json"}
    elif auth_type == "api_key":
        return {credentials.get("header_name", "X-API-Key"): credentials["api_key"],
                "Content-Type": "application/json"}
    elif auth_type == "basic":
        import base64
        creds = base64.b64encode(
            f"{credentials['username']}:{credentials['password']}".encode()
        ).decode()
        return {"Authorization": f"Basic {creds}",
                "Content-Type": "application/json"}
    else:
        raise ValueError(f"Unsupported auth type: {auth_type}")


def fetch_page(url, headers, params, attempt=1):
    try:
        response = requests.get(url, headers=headers, params=params, timeout=30)

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", RATE_LIMIT_SLEEP_SECONDS))
            logger.warning(f"Rate limited. Sleeping {retry_after}s before retry.")
            time.sleep(retry_after)
            return fetch_page(url, headers, params, attempt)

        response.raise_for_status()
        return response.json()

    except requests.exceptions.RequestException as e:
        if attempt <= MAX_RETRIES:
            sleep_time = RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
            logger.warning(f"Request failed (attempt {attempt}/{MAX_RETRIES}). Retrying in {sleep_time}s. Error: {e}")
            time.sleep(sleep_time)
            return fetch_page(url, headers, params, attempt + 1)
        else:
            raise RuntimeError(f"API request failed after {MAX_RETRIES} retries: {e}")


def paginate(base_url, endpoint, headers, page_size) -> Generator[Dict[Any, Any], None, None]:
    page = 1
    total_fetched = 0

    while True:
        params = {"page": page, "per_page": page_size}
        url = f"{base_url}{endpoint}"

        logger.info(f"Fetching page {page} from {url}")
        response_data = fetch_page(url, headers, params)

        # Handle both list responses and paginated envelope responses
        if isinstance(response_data, list):
            records = response_data
            has_more = len(records) == page_size
        elif isinstance(response_data, dict):
            records = response_data.get("data", response_data.get("results", response_data.get("items", [])))
            total = response_data.get("total", response_data.get("count", None))
            has_more = total is not None and total_fetched + len(records) < total
        else:
            records = []
            has_more = False

        if not records:
            logger.info(f"No more records. Total fetched: {total_fetched}")
            break

        for record in records:
            yield record

        total_fetched += len(records)
        logger.info(f"Page {page} done. Fetched {len(records)} records. Total: {total_fetched}")

        if not has_more:
            break

        page += 1
        time.sleep(RATE_LIMIT_SLEEP_SECONDS)


def write_to_s3(records, spark, bucket, prefix, job_name):
    if not records:
        logger.info("No records to write")
        return

    df = spark.createDataFrame(records)
    df = df.withColumn("_loaded_at", F.current_timestamp()) \
           .withColumn("_glue_job", F.lit(job_name)) \
           .withColumn("_load_date", F.current_date())

    s3_path = f"s3://{bucket}/{prefix}"
    df.write.mode("append").partitionBy("_load_date").parquet(s3_path)

    logger.info(f"Wrote {len(records)} records to {s3_path}")
    return df.count()


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "API_SECRET_NAME",
        "API_BASE_URL",
        "API_ENDPOINT",
        "PAGE_SIZE",
        "TARGET_BUCKET",
        "TARGET_PREFIX",
    ])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    try:
        credentials = get_api_credentials(args["API_SECRET_NAME"])
        headers = build_headers(credentials)

        logger.info(f"Starting API ingestion from {args['API_BASE_URL']}{args['API_ENDPOINT']}")

        records = list(paginate(
            args["API_BASE_URL"],
            args["API_ENDPOINT"],
            headers,
            int(args.get("PAGE_SIZE", 100))
        ))

        logger.info(f"Total records fetched: {len(records)}")

        write_to_s3(records, spark, args["TARGET_BUCKET"], args["TARGET_PREFIX"], args["JOB_NAME"])

        logger.info("REST API ingestion complete")

    except Exception as e:
        logger.error(f"API ingestion job failed: {str(e)}")
        raise

    job.commit()


if __name__ == "__main__":
    main()
