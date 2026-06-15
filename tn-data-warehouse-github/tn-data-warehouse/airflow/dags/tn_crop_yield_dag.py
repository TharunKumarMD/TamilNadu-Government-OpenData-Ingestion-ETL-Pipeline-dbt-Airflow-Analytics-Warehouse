"""
Airflow DAG: Tamil Nadu Crop Yield Ingestion
Runs quarterly. Full refresh with upsert — idempotent.
"""

import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

sys.path.insert(0, "/opt/airflow/ingestion")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
}

dag = DAG(
    dag_id="tn_crop_yield_ingestion",
    description="Ingest district-wise crop production and yield data for Tamil Nadu",
    schedule_interval="0 4 1 */3 *",  # quarterly: 1st day of Jan, Apr, Jul, Oct
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["tn-warehouse", "ingestion", "agriculture"],
    doc_md="""
## TN Crop Yield Ingestion

Pulls district-season-crop level production statistics.

**Source**: data.gov.in — Crop Production Statistics TN

**Target**: `raw.crop_yield_raw`

**Upsert key**: `(district_name, crop_year, season, crop_name)`
    """,
)


def run_crop_yield_ingestion(**context):
    from crop_yield_loader import CropYieldLoader
    loader = CropYieldLoader()
    summary = loader.run()
    context["task_instance"].xcom_push(key="run_summary", value=summary)
    if summary["status"] != "success":
        raise RuntimeError(f"Ingestion failed: {summary['error']}")
    return summary["rows_loaded"]


def log_summary(**context):
    ti = context["task_instance"]
    summary = ti.xcom_pull(task_ids="ingest_crop_yield", key="run_summary")
    print(f"Crop yield ingestion summary: {summary}")


start = EmptyOperator(task_id="start", dag=dag)

ingest = PythonOperator(
    task_id="ingest_crop_yield",
    python_callable=run_crop_yield_ingestion,
    dag=dag,
)

log = PythonOperator(
    task_id="log_summary",
    python_callable=log_summary,
    dag=dag,
)

end = EmptyOperator(task_id="end", dag=dag)

start >> ingest >> log >> end
