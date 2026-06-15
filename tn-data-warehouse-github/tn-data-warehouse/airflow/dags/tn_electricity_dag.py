"""
Airflow DAG: Tamil Nadu Electricity Consumption Ingestion
Runs monthly on the 5th (gives TNEB time to publish previous month data).
"""

import sys
from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

sys.path.insert(0, "/opt/airflow/ingestion")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=15),
    "email_on_failure": False,
}

dag = DAG(
    dag_id="tn_electricity_ingestion",
    description="Ingest monthly electricity consumption data by district and consumer category",
    schedule_interval="0 5 5 * *",  # 5 AM on the 5th of every month
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["tn-warehouse", "ingestion", "electricity"],
    doc_md="""
## TN Electricity Ingestion

Pulls monthly district-wise electricity consumption from TNEB open data.

**Target**: `raw.electricity_raw`

**Upsert key**: `(district_name, financial_year, month, consumer_category)`
    """,
)


def run_electricity_ingestion(**context):
    from electricity_loader import ElectricityLoader
    loader = ElectricityLoader()
    summary = loader.run()
    context["task_instance"].xcom_push(key="run_summary", value=summary)
    if summary["status"] != "success":
        raise RuntimeError(f"Ingestion failed: {summary['error']}")
    return summary


start = EmptyOperator(task_id="start", dag=dag)

ingest = PythonOperator(
    task_id="ingest_electricity",
    python_callable=run_electricity_ingestion,
    dag=dag,
)

end = EmptyOperator(task_id="end", dag=dag)

start >> ingest >> end
