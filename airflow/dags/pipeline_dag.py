"""
Airflow DAG: End-to-End Data Pipeline
---------------------------------------
Orchestrates the full pipeline:
  1. Trigger AWS Glue ingestion jobs (batch, CDC, API, SFTP)
  2. Wait for Glue jobs to complete
  3. Run dbt Bronze layer with data quality tests
  4. Run dbt Silver layer
  5. Run dbt Gold layer
  6. Send success or failure notification

Required Airflow Variables (set in Airflow UI or via CLI):
  pipeline_glue_batch_job_name
  pipeline_glue_cdc_job_name
  pipeline_glue_api_job_name
  pipeline_glue_sftp_job_name
  pipeline_aws_region
  pipeline_dbt_project_dir
  pipeline_slack_webhook_url     (optional)
  pipeline_pagerduty_key         (optional)

Required Airflow Connections:
  aws_default    AWS connection with appropriate IAM permissions
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.utils.trigger_rule import TriggerRule
import requests
import logging

logger = logging.getLogger(__name__)

# ── DAG defaults ────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}

AWS_REGION = Variable.get("pipeline_aws_region", default_var="us-east-1")
DBT_PROJECT_DIR = Variable.get("pipeline_dbt_project_dir", default_var="/opt/airflow/dbt")


# ── Notification helpers ─────────────────────────────────────────────────────

def notify_slack(context, status):
    webhook_url = Variable.get("pipeline_slack_webhook_url", default_var=None)
    if not webhook_url:
        return

    dag_id = context["dag"].dag_id
    run_id = context["run_id"]
    task_id = context["task"].task_id
    log_url = context.get("task_instance").log_url

    color = "good" if status == "success" else "danger"
    emoji = ":white_check_mark:" if status == "success" else ":red_circle:"

    payload = {
        "attachments": [{
            "color": color,
            "text": f"{emoji} *Pipeline {status.upper()}*\nDAG: `{dag_id}`\nRun: `{run_id}`\nTask: `{task_id}`\n<{log_url}|View Logs>"
        }]
    }

    try:
        requests.post(webhook_url, json=payload, timeout=10)
    except Exception as e:
        logger.warning(f"Slack notification failed: {e}")


def on_failure_callback(context):
    notify_slack(context, "failure")


def on_success_callback(context):
    notify_slack(context, "success")


# ── DAG definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="aws_data_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end data pipeline: Glue ingestion + dbt transformations",
    schedule_interval="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "glue", "dbt"],
    on_failure_callback=on_failure_callback,
    on_success_callback=on_success_callback,
) as dag:

    start = DummyOperator(task_id="start")

    # ── Glue Ingestion Jobs ──────────────────────────────────────────────────

    trigger_batch = GlueJobOperator(
        task_id="trigger_glue_batch",
        job_name=Variable.get("pipeline_glue_batch_job_name", default_var="s3-batch-ingest"),
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        wait_for_completion=False,
    )

    trigger_cdc = GlueJobOperator(
        task_id="trigger_glue_cdc",
        job_name=Variable.get("pipeline_glue_cdc_job_name", default_var="cdc-ingest"),
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        wait_for_completion=False,
    )

    trigger_api = GlueJobOperator(
        task_id="trigger_glue_api",
        job_name=Variable.get("pipeline_glue_api_job_name", default_var="rest-api-ingest"),
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        wait_for_completion=False,
    )

    trigger_sftp = GlueJobOperator(
        task_id="trigger_glue_sftp",
        job_name=Variable.get("pipeline_glue_sftp_job_name", default_var="sftp-ingest"),
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        wait_for_completion=False,
    )

    # ── Glue Job Sensors ─────────────────────────────────────────────────────

    wait_batch = GlueJobSensor(
        task_id="wait_glue_batch",
        job_name=Variable.get("pipeline_glue_batch_job_name", default_var="s3-batch-ingest"),
        run_id="{{ task_instance.xcom_pull('trigger_glue_batch') }}",
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        poke_interval=30,
        timeout=3600,
    )

    wait_cdc = GlueJobSensor(
        task_id="wait_glue_cdc",
        job_name=Variable.get("pipeline_glue_cdc_job_name", default_var="cdc-ingest"),
        run_id="{{ task_instance.xcom_pull('trigger_glue_cdc') }}",
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        poke_interval=30,
        timeout=3600,
    )

    wait_api = GlueJobSensor(
        task_id="wait_glue_api",
        job_name=Variable.get("pipeline_glue_api_job_name", default_var="rest-api-ingest"),
        run_id="{{ task_instance.xcom_pull('trigger_glue_api') }}",
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        poke_interval=30,
        timeout=3600,
    )

    wait_sftp = GlueJobSensor(
        task_id="wait_glue_sftp",
        job_name=Variable.get("pipeline_glue_sftp_job_name", default_var="sftp-ingest"),
        run_id="{{ task_instance.xcom_pull('trigger_glue_sftp') }}",
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
        poke_interval=30,
        timeout=3600,
    )

    all_ingestion_complete = DummyOperator(
        task_id="all_ingestion_complete",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── dbt Transformations ──────────────────────────────────────────────────

    dbt_bronze = BashOperator(
        task_id="dbt_bronze",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} &&
            dbt run --select bronze --target prod &&
            dbt test --select bronze --target prod
        """,
    )

    dbt_silver = BashOperator(
        task_id="dbt_silver",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} &&
            dbt run --select silver --target prod &&
            dbt test --select silver --target prod
        """,
    )

    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} &&
            dbt run --select gold --target prod &&
            dbt test --select gold --target prod
        """,
    )

    pipeline_success = DummyOperator(
        task_id="pipeline_success",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── DAG Dependencies ─────────────────────────────────────────────────────

    start >> [trigger_batch, trigger_cdc, trigger_api, trigger_sftp]

    trigger_batch >> wait_batch
    trigger_cdc   >> wait_cdc
    trigger_api   >> wait_api
    trigger_sftp  >> wait_sftp

    [wait_batch, wait_cdc, wait_api, wait_sftp] >> all_ingestion_complete

    all_ingestion_complete >> dbt_bronze >> dbt_silver >> dbt_gold >> pipeline_success
