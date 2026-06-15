"""
Airflow DAG: Tamil Nadu Rainfall Ingestion
Runs monthly. Idempotent — safe to re-trigger.
"""

import sys
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

sys.path.insert(0, "/opt/airflow/ingestion")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="tn_rainfall_ingestion",
    description="Ingest district-wise monthly rainfall data for Tamil Nadu",
    schedule_interval="0 3 1 * *",  # 3 AM on 1st of every month
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["tn-warehouse", "ingestion", "rainfall"],
    doc_md="""
## TN Rainfall Ingestion

Pulls district-wise monthly rainfall data from data.gov.in.

**Source**: data.gov.in Resource ID `9ef84268-d588-465a-a308-a864a43d0070`

**Target table**: `raw.rainfall_raw`

**Upsert key**: `(district_name, year, month)` — idempotent re-runs safe.
    """,
)


def run_rainfall_ingestion(**context):
    from rainfall_loader import RainfallLoader
    loader = RainfallLoader()
    summary = loader.run()

    # Push summary to XCom for downstream tasks / monitoring
    context["task_instance"].xcom_push(key="run_summary", value=summary)

    if summary["status"] != "success":
        raise RuntimeError(f"Ingestion failed: {summary['error']}")

    return summary["rows_loaded"]


def validate_row_count(**context):
    """Fail DAG if zero rows were loaded — catches silent data issues."""
    ti = context["task_instance"]
    rows = ti.xcom_pull(task_ids="ingest_rainfall", key="run_summary")
    if rows and rows.get("rows_loaded", 0) == 0:
        raise ValueError("Ingestion returned 0 rows — check data source")


start = EmptyOperator(task_id="start", dag=dag)

ingest = PythonOperator(
    task_id="ingest_rainfall",
    python_callable=run_rainfall_ingestion,
    dag=dag,
)

validate = PythonOperator(
    task_id="validate_row_count",
    python_callable=validate_row_count,
    dag=dag,
)

end = EmptyOperator(task_id="end", dag=dag)

start >> ingest >> validate >> end
