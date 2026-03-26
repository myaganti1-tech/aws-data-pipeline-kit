# AWS Data Pipeline Starter Kit

![CI](https://github.com/myaganti1-tech/aws-data-pipeline-kit/actions/workflows/ci.yml/badge.svg)
![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Python](https://img.shields.io/badge/python-3.9%2B-blue.svg)
![dbt](https://img.shields.io/badge/dbt-1.7%2B-orange.svg)

A production-ready reference implementation for building end-to-end data pipelines on AWS. Covers the full **Medallion Architecture** (Bronze, Silver, Gold) with built-in data quality checks, schema evolution handling, CDC ingestion, and end-to-end Airflow orchestration.

Built by a data engineer with 11 years of experience delivering AWS data platforms. This kit fills the gap between tutorial examples and real production pipelines.

## What problem does this solve

Most open source dbt and Glue examples show pieces in isolation. This project shows how everything fits together in production: how Glue feeds Bronze models, how schema evolution is handled automatically, how quality failures block promotion, how Airflow orchestrates the full dependency chain, and how CDC, REST API, SFTP, and batch patterns are implemented consistently.

## Architecture

```
Sources (SFTP / REST API / RDBMS CDC / S3 File Drops)
        │
        ▼
  AWS Glue Jobs ──────────────── AWS Glue Catalog
  (Ingestion)                    (Schema + Lineage)
        │
        ▼
  S3 Raw Landing Zone (Bronze)
        │
        ▼
  dbt Transformations
  ├── Bronze  (raw, schema-validated)
  ├── Silver  (cleaned, deduplicated)
  └── Gold    (aggregated, business-ready)
        │
        ▼
  Snowflake / Redshift
        │
        ▼
  Apache Airflow (Orchestration + Alerting)
```

Full details: [docs/architecture.md](docs/architecture.md)

## Project Structure

```
aws-data-pipeline-kit/
├── dbt/
│   ├── models/bronze/    # Raw ingestion with schema validation
│   ├── models/silver/    # Cleaned and standardized models
│   ├── models/gold/      # Business-ready aggregations
│   └── macros/           # Schema evolution handler
├── glue/
│   ├── batch/            # S3 flat file ingestion
│   ├── cdc/              # Change Data Capture via AWS DMS
│   ├── api/              # REST API with pagination and rate limiting
│   └── sftp/             # SFTP file pickup
├── airflow/dags/         # End-to-end orchestration DAG
├── docs/                 # Architecture and setup guides
├── .github/workflows/    # CI pipeline (dbt tests + lint + security scan)
└── data_quality_config.yml
```

## Quick Start

```bash
git clone https://github.com/myaganti1-tech/aws-data-pipeline-kit.git
cd aws-data-pipeline-kit
pip install -r requirements.txt

# Configure and run dbt
cd dbt
dbt debug
dbt run
dbt test
```

Full setup: [docs/connector_setup.md](docs/connector_setup.md)

## Ingestion Patterns

| Pattern | Script | Use Case |
|---|---|---|
| S3 Batch | `glue/batch/s3_batch_ingest.py` | Nightly file drops, vendor extracts |
| CDC | `glue/cdc/cdc_ingest.py` | Real-time RDBMS sync via AWS DMS |
| REST API | `glue/api/rest_api_ingest.py` | SaaS platforms, paginated APIs |
| SFTP | `glue/sftp/sftp_ingest.py` | Vendor file feeds, partner transfers |

## Data Quality

Checks run at every layer. Failures block promotion and route alerts to PagerDuty or Slack. Configured per source in `data_quality_config.yml`.

## Schema Evolution

The `handle_schema_evolution` macro automatically detects new columns upstream and runs `ALTER TABLE ... ADD COLUMN` before dbt executes. Pipelines never fail due to schema changes.

## CI/CD

GitHub Actions runs on every push: dbt compile, dbt tests, flake8 lint, black formatting, and bandit security scan.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to add connectors, dbt patterns, or documentation.

## License

MIT
