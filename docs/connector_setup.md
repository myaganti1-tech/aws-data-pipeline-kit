# Connector Setup Guide

Step-by-step instructions for configuring each ingestion connector.

---

## REST API Connector

### 1. Store credentials in AWS Secrets Manager

Create a secret with the following JSON structure. Choose the auth type that matches your API.

**Bearer token auth:**
```json
{
  "auth_type": "bearer",
  "token": "your-bearer-token-here"
}
```

**API key auth:**
```json
{
  "auth_type": "api_key",
  "header_name": "X-API-Key",
  "api_key": "your-api-key-here"
}
```

**Basic auth:**
```json
{
  "auth_type": "basic",
  "username": "your-username",
  "password": "your-password"
}
```

### 2. Create the Glue job

In the AWS Glue console:
- Script location: `s3://your-scripts-bucket/glue/api/rest_api_ingest.py`
- Glue version: Glue 4.0
- Worker type: G.1X
- Number of workers: 2

Set job parameters:
```
--API_SECRET_NAME     my-api-credentials
--API_BASE_URL        https://api.yourvendor.com
--API_ENDPOINT        /v1/records
--PAGE_SIZE           100
--TARGET_BUCKET       your-raw-data-bucket
--TARGET_PREFIX       raw/api/records/
--JOB_NAME            rest-api-ingest
```

### 3. IAM permissions required

The Glue job IAM role needs:
```json
{
  "Effect": "Allow",
  "Action": [
    "secretsmanager:GetSecretValue",
    "s3:PutObject",
    "s3:GetObject",
    "glue:UpdateTable",
    "glue:GetTable"
  ],
  "Resource": "*"
}
```

---

## SFTP Connector

### 1. Store SFTP credentials in AWS Secrets Manager

**Password auth:**
```json
{
  "host": "sftp.yourvendor.com",
  "port": 22,
  "username": "your-sftp-username",
  "password": "your-sftp-password"
}
```

**Private key auth:**
```json
{
  "host": "sftp.yourvendor.com",
  "port": 22,
  "username": "your-sftp-username",
  "private_key": "-----BEGIN RSA PRIVATE KEY-----\n..."
}
```

### 2. Create DynamoDB table for file tracking

```bash
aws dynamodb create-table \
  --table-name pipeline-processed-files \
  --attribute-definitions \
    AttributeName=job_name,AttributeType=S \
    AttributeName=file_name,AttributeType=S \
  --key-schema \
    AttributeName=job_name,KeyType=HASH \
    AttributeName=file_name,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

### 3. Create the Glue job

Set job parameters:
```
--SFTP_SECRET_NAME    my-sftp-credentials
--SFTP_REMOTE_DIR     /outbound/daily/
--FILE_PATTERN        records_*.csv
--TARGET_BUCKET       your-raw-data-bucket
--TARGET_PREFIX       raw/sftp/records/
--PROCESSED_TABLE     pipeline-processed-files
--JOB_NAME            sftp-ingest
```

---

## CDC Connector

### 1. Set up AWS DMS replication instance

Create a DMS replication instance and configure:
- Source endpoint: your RDBMS (PostgreSQL, MySQL, Oracle, SQL Server)
- Target endpoint: S3 bucket
- Task type: Full load and CDC

### 2. Create DynamoDB table for watermarks

```bash
aws dynamodb create-table \
  --table-name pipeline-watermarks \
  --attribute-definitions \
    AttributeName=job_name,AttributeType=S \
  --key-schema \
    AttributeName=job_name,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

### 3. Create the Glue job

Set job parameters:
```
--CDC_BUCKET          your-dms-output-bucket
--CDC_PREFIX          dms/your-table-name/
--TARGET_DATABASE     your-glue-database
--TARGET_TABLE        your-target-table
--PRIMARY_KEY         id
--WATERMARK_TABLE     pipeline-watermarks
--JOB_NAME            cdc-ingest
```

---

## S3 Batch Connector

### 1. Configure your source system to drop files

Direct your source system to drop files in this format:
```
s3://your-landing-bucket/landing/source-name/YYYY/MM/DD/filename.csv
```

Supported formats: `csv`, `json`, `parquet`

### 2. Create the Glue job

Set job parameters:
```
--SOURCE_BUCKET       your-landing-bucket
--SOURCE_PREFIX       landing/source-name/
--FILE_FORMAT         csv
--TARGET_TABLE        raw.source_name
--GLUE_DATABASE       your-glue-database
--GLUE_TABLE          source_name
--PARTITION_COL       event_date
--SECRET_NAME         your-db-credentials
--JOB_NAME            s3-batch-ingest
```

---

## Airflow Setup

### 1. Set Airflow Variables

In the Airflow UI go to Admin > Variables and add:

| Key | Example Value |
|---|---|
| pipeline_glue_batch_job_name | s3-batch-ingest |
| pipeline_glue_cdc_job_name | cdc-ingest |
| pipeline_glue_api_job_name | rest-api-ingest |
| pipeline_glue_sftp_job_name | sftp-ingest |
| pipeline_aws_region | us-east-1 |
| pipeline_dbt_project_dir | /opt/airflow/dbt |
| pipeline_slack_webhook_url | https://hooks.slack.com/... |

### 2. Set Airflow Connection

In Admin > Connections, add:

- Connection ID: `aws_default`
- Connection Type: `Amazon Web Services`
- Extra: `{"region_name": "us-east-1"}`

Use IAM role attached to the Airflow instance rather than access keys where possible.

### 3. Copy the DAG file

```bash
cp airflow/dags/pipeline_dag.py $AIRFLOW_HOME/dags/
```

The DAG will appear in the Airflow UI within 30 seconds.
