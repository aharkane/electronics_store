"""
Electronics Store — Airflow DAG
===============================
Orchestrates the ETL pipeline:
  1. generate_data  — Create fake business data (simulates source system)
  2. extract_data   — Read JSON files from staging
  3. transform_data — Clean, calculate, enrich
  4. load_data      — Insert into PostgreSQL
  5. cleanup        — Remove processed files

Schedule: Every day at 8:00 AM (French business hours)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

import sys
import os

# Add scripts directory to Python path so we can import our modules
sys.path.insert(0, "/opt/airflow/scripts")


# ---------------------------------------------------------------------------
# DAG default arguments
# ---------------------------------------------------------------------------
default_args = {
    "owner": "electronics-store",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


# ---------------------------------------------------------------------------
# Task functions (thin wrappers that call our ETL modules)
# ---------------------------------------------------------------------------
def task_generate(**kwargs):
    """Generate a new batch of business data."""
    from data_generator import run_generator
    result = run_generator()
    # Push file info to XCom so next tasks know what was generated
    kwargs["ti"].xcom_push(key="generated_files", value=result)
    return result


def task_extract(**kwargs):
    """Extract data from staging JSON files."""
    from etl import extract
    raw_data = extract()
    # Push extracted data to XCom
    kwargs["ti"].xcom_push(key="raw_data", value=raw_data)
    return f"Extracted {sum(len(v) for v in raw_data.values())} records"


def task_transform(**kwargs):
    """Transform the extracted data."""
    from etl import transform
    ti = kwargs["ti"]
    raw_data = ti.xcom_pull(task_ids="extract_data", key="raw_data")
    transformed_data = transform(raw_data)
    ti.xcom_push(key="transformed_data", value=transformed_data)
    return f"Transformed {sum(len(v) for v in transformed_data.values())} records"


def task_load(**kwargs):
    """Load transformed data into PostgreSQL."""
    from etl import load
    ti = kwargs["ti"]
    transformed_data = ti.xcom_pull(task_ids="transform_data", key="transformed_data")
    load(transformed_data)
    return "Load complete"


def task_cleanup(**kwargs):
    """Clean up staging files after successful load."""
    from etl import cleanup_staging
    cleanup_staging()
    return "Cleanup complete"


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="electronics_store_etl",
    default_args=default_args,
    description="ETL pipeline for Electronics Store e-commerce data",
    schedule_interval="0 8 * * *",   # Every day at 08:00
    start_date=datetime(2024, 1, 1),
    catchup=False,                    # Don't backfill past runs
    tags=["etl", "e-commerce", "electronics-store"],
) as dag:

    # Task 1: Generate fake business data
    generate = PythonOperator(
        task_id="generate_data",
        python_callable=task_generate,
    )

    # Task 2: Extract from staging
    extract = PythonOperator(
        task_id="extract_data",
        python_callable=task_extract,
    )

    # Task 3: Transform
    transform = PythonOperator(
        task_id="transform_data",
        python_callable=task_transform,
    )

    # Task 4: Load into PostgreSQL
    load = PythonOperator(
        task_id="load_data",
        python_callable=task_load,
    )

    # Task 5: Cleanup staging files
    cleanup = PythonOperator(
        task_id="cleanup_staging",
        python_callable=task_cleanup,
    )

    # ---------------------------------------------------------------------------
    # Task dependencies (the pipeline flow)
    # ---------------------------------------------------------------------------
    generate >> extract >> transform >> load >> cleanup
