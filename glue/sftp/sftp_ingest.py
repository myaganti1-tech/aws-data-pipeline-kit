"""
AWS Glue Job: SFTP Ingestion
------------------------------
Connects to an SFTP server, downloads new files, uploads them to S3,
and triggers downstream processing. Uses AWS Secrets Manager for
SFTP credentials and tracks processed files in DynamoDB.

Job Parameters:
  --SFTP_SECRET_NAME    AWS Secrets Manager secret (host, user, password/key)
  --SFTP_REMOTE_DIR     Remote directory to poll (e.g. /outbound/orders/)
  --FILE_PATTERN        File name pattern to match (e.g. orders_*.csv)
  --TARGET_BUCKET       S3 bucket for uploaded files
  --TARGET_PREFIX       S3 key prefix (e.g. raw/sftp/orders/)
  --PROCESSED_TABLE     DynamoDB table to track processed files
  --JOB_NAME            Glue job name
"""

import sys
import os
import boto3
import json
import logging
import tempfile
import fnmatch
from datetime import datetime, timezone

import paramiko

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_sftp_credentials(secret_name, region="us-east-1"):
    client = boto3.client("secretsmanager", region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])


def connect_sftp(credentials):
    transport = paramiko.Transport((credentials["host"], int(credentials.get("port", 22))))

    if "private_key" in credentials:
        import io
        key = paramiko.RSAKey.from_private_key(io.StringIO(credentials["private_key"]))
        transport.connect(username=credentials["username"], pkey=key)
    else:
        transport.connect(username=credentials["username"], password=credentials["password"])

    sftp = paramiko.SFTPClient.from_transport(transport)
    logger.info(f"Connected to SFTP: {credentials['host']}")
    return sftp, transport


def get_processed_files(dynamodb_table, job_name, region="us-east-1"):
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(dynamodb_table)
    response = table.query(
        KeyConditionExpression=boto3.dynamodb.conditions.Key("job_name").eq(job_name)
    )
    return {item["file_name"] for item in response.get("Items", [])}


def mark_file_processed(dynamodb_table, job_name, file_name, region="us-east-1"):
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(dynamodb_table)
    table.put_item(Item={
        "job_name": job_name,
        "file_name": file_name,
        "processed_at": datetime.now(timezone.utc).isoformat()
    })


def upload_to_s3(local_path, bucket, prefix, file_name, region="us-east-1"):
    s3_client = boto3.client("s3", region_name=region)
    s3_key = f"{prefix}{file_name}"
    s3_client.upload_file(local_path, bucket, s3_key)
    logger.info(f"Uploaded {file_name} to s3://{bucket}/{s3_key}")
    return s3_key


def process_sftp_files(sftp, remote_dir, file_pattern, bucket, prefix,
                       dynamodb_table, job_name):
    processed_files = get_processed_files(dynamodb_table, job_name)
    files_uploaded = []

    try:
        remote_files = sftp.listdir(remote_dir)
    except FileNotFoundError:
        logger.error(f"Remote directory not found: {remote_dir}")
        return files_uploaded

    matching_files = [f for f in remote_files if fnmatch.fnmatch(f, file_pattern)]
    new_files = [f for f in matching_files if f not in processed_files]

    logger.info(f"Found {len(matching_files)} matching files, {len(new_files)} new files to process")

    for file_name in new_files:
        remote_path = os.path.join(remote_dir, file_name)

        with tempfile.NamedTemporaryFile(delete=False, suffix=os.path.splitext(file_name)[1]) as tmp:
            local_path = tmp.name

        try:
            logger.info(f"Downloading {remote_path}")
            sftp.get(remote_path, local_path)

            s3_key = upload_to_s3(local_path, bucket, prefix, file_name)
            mark_file_processed(dynamodb_table, job_name, file_name)
            files_uploaded.append({"file_name": file_name, "s3_key": s3_key})

        except Exception as e:
            logger.error(f"Failed to process {file_name}: {str(e)}")

        finally:
            if os.path.exists(local_path):
                os.remove(local_path)

    return files_uploaded


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "SFTP_SECRET_NAME",
        "SFTP_REMOTE_DIR",
        "FILE_PATTERN",
        "TARGET_BUCKET",
        "TARGET_PREFIX",
        "PROCESSED_TABLE",
    ])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    sftp = None
    transport = None

    try:
        credentials = get_sftp_credentials(args["SFTP_SECRET_NAME"])
        sftp, transport = connect_sftp(credentials)

        uploaded = process_sftp_files(
            sftp,
            args["SFTP_REMOTE_DIR"],
            args["FILE_PATTERN"],
            args["TARGET_BUCKET"],
            args["TARGET_PREFIX"],
            args["PROCESSED_TABLE"],
            args["JOB_NAME"]
        )

        logger.info(f"SFTP ingestion complete. Files uploaded: {len(uploaded)}")

    except Exception as e:
        logger.error(f"SFTP job failed: {str(e)}")
        raise

    finally:
        if sftp:
            sftp.close()
        if transport:
            transport.close()

    job.commit()


if __name__ == "__main__":
    main()
