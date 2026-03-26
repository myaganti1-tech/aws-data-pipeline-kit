# Architecture Guide

## Overview

This project implements a modern cloud data platform on AWS using the Medallion Architecture pattern. Data flows from source systems through three layers of quality and transformation before reaching the consumption layer.

## Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                        SOURCE SYSTEMS                           │
│  REST APIs │ SFTP Servers │ RDBMS (CDC) │ S3 File Drops        │
└─────────────────────┬───────────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                     AWS GLUE JOBS                               │
│                   (Ingestion Layer)                             │
│                                                                 │
│  rest_api_ingest.py  │  sftp_ingest.py                         │
│  cdc_ingest.py       │  s3_batch_ingest.py                     │
└─────────────────────┬───────────────────────────────────────────┘
                      │
          ┌───────────┴────────────┐
          ▼                        ▼
┌──────────────────┐   ┌──────────────────────┐
│  S3 Raw Landing  │   │   AWS Glue Catalog   │
│  Zone (Bronze)   │   │  (Schema Registry    │
│                  │   │   and Lineage)        │
└────────┬─────────┘   └──────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    dbt TRANSFORMATIONS                          │
│                                                                 │
│  Bronze Layer    Silver Layer         Gold Layer               │
│  (Raw + Schema   (Clean +             (Business Ready +        │
│   Validated)      Standardized)        Aggregated)             │
└─────────────────────┬───────────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────────┐
│              SNOWFLAKE / REDSHIFT (Consumption)                 │
│          BI Tools │ ML Models │ APIs │ Reports                 │
└─────────────────────────────────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                APACHE AIRFLOW (Orchestration)                   │
│     Scheduling │ Dependencies │ Monitoring │ Alerting          │
└─────────────────────────────────────────────────────────────────┘
```

## Medallion Architecture Layers

### Bronze Layer (Raw)

The Bronze layer is the raw landing zone. Data arrives exactly as it came from the source system with no transformations applied.

**What happens here:**
- Source data lands in S3 via Glue ingestion jobs
- dbt reads from the raw S3 tables via external tables or Snowflake stages
- Schema validation rejects rows missing primary keys
- Metadata columns are added: `_ingested_at`, `_dbt_run_id`, `_source_table`
- Data is stored in original format with no type casting or business logic

**Why this matters:**
The Bronze layer is your source of truth for raw data. If a Silver or Gold model has a bug, you can always reprocess from Bronze without re-running the ingestion jobs.

### Silver Layer (Cleaned)

The Silver layer contains standardized, cleaned data. One clean row per source record.

**What happens here:**
- Type casting to correct data types
- Null handling with sensible defaults
- String trimming and case normalization
- Deduplication using window functions (keep latest record per primary key)
- Column renaming to consistent naming conventions

**What does NOT happen here:**
- No aggregations
- No joins between sources
- No business logic calculations

### Gold Layer (Business Ready)

The Gold layer contains aggregated, business-ready data consumed by BI tools and downstream applications.

**What happens here:**
- Aggregations by business dimensions (user, date, product, region)
- Joins between Silver models
- Business metric calculations
- Star schema structures for BI tools

## Ingestion Patterns

### Batch (S3 File Drop)

Used when source systems drop files to S3 on a schedule.

```
Source System
    │
    │  drops CSV/JSON/Parquet files
    ▼
S3 Landing Bucket (s3://bucket/landing/source_name/)
    │
    │  AWS Glue reads and processes
    ▼
S3 Raw Zone (partitioned by date)
    │
    │  dbt reads via external table
    ▼
Bronze Layer
```

**Best for:** Nightly extracts, vendor file feeds, legacy system exports

### CDC (Change Data Capture)

Used when you need near real-time sync of row-level changes from a relational database.

```
RDBMS (Postgres, MySQL, Oracle)
    │
    │  AWS DMS captures INSERT/UPDATE/DELETE
    ▼
S3 CDC Output (DMS format)
    │
    │  Glue cdc_ingest.py processes operations
    ▼
Target Table (upsert pattern)
    │
    │  Deletes written to audit table
    ▼
Bronze Layer (current state)
```

**Best for:** Operational databases, transactional systems, inventory systems

### REST API

Used when source systems expose data via paginated REST APIs.

```
REST API (Workday, Salesforce, custom)
    │
    │  Paginated requests with rate limiting
    ▼
Glue rest_api_ingest.py
    │
    │  Writes Parquet partitioned by load date
    ▼
S3 Raw Zone
    │
    │  dbt reads via external table
    ▼
Bronze Layer
```

**Best for:** SaaS platforms, third-party data providers, internal microservices

### SFTP

Used when vendors or partners deliver files via SFTP.

```
SFTP Server (vendor/partner)
    │
    │  Glue sftp_ingest.py downloads new files
    ▼
S3 Raw Zone
    │
    │  Processed file names tracked in DynamoDB
    │  (prevents duplicate processing)
    ▼
Bronze Layer
```

**Best for:** Vendor feeds, bank file transfers, healthcare data exchanges

## Data Quality Framework

Every layer runs quality checks before data moves downstream.

| Check Type | Bronze | Silver | Gold |
|---|---|---|---|
| Not null on primary key | Yes | Yes | Yes |
| Unique primary key | Yes | Yes | Yes |
| Accepted values | Yes | Yes | No |
| Record count threshold | Yes | Yes | Yes |
| Freshness check | Yes | No | No |
| Referential integrity | No | Yes | Yes |

Failures at any layer block promotion to the next layer and trigger an alert via PagerDuty or Slack.

## Schema Evolution Handling

When source systems add new columns, the `handle_schema_evolution` dbt macro:

1. Detects columns present in source but missing in target
2. Runs `ALTER TABLE ... ADD COLUMN` automatically
3. Logs each new column added with its data type
4. Downstream models continue to work because they select specific columns

This means pipelines never fail due to upstream schema changes.

## Orchestration

Apache Airflow orchestrates the full pipeline in this order:

1. All four Glue ingestion jobs trigger in parallel
2. Airflow sensors wait for each Glue job to complete
3. Once all ingestion is complete, dbt Bronze runs
4. dbt Bronze tests must pass before Silver starts
5. dbt Silver runs and tests
6. dbt Gold runs and tests
7. Success notification sent to Slack

If any step fails, the pipeline stops and sends a failure alert with a direct link to the Airflow logs.

## AWS Services Used

| Service | Purpose |
|---|---|
| S3 | Raw data storage and landing zone |
| AWS Glue | Serverless Spark for ingestion jobs |
| AWS Glue Catalog | Schema registry and data lineage |
| AWS DMS | Change Data Capture from RDBMS |
| AWS Secrets Manager | Credential storage for connectors |
| DynamoDB | Watermark tracking for CDC and SFTP |
| Amazon Kinesis | Real-time streaming ingestion |
| CloudWatch | Glue job monitoring and alerting |
| IAM | Fine-grained access control per connector |
