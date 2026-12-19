from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import sys

from pathlib import Path

# Resolve scripts inside the container's mounted project directory.
PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
PYTHON = sys.executable

default_args = {
    "owner": "atlaspulse",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
    "email_on_retry": False,
}

def run_script(script):
    subprocess.run([PYTHON, script], cwd=PROJECT_ROOT, check=True)


def run_glue_etl():
    run_script("glue_jobs/aurora_to_s3.py")


def run_silver():
    run_script("streaming/spark_silver.py")


def run_quality():
    run_script("quality/expectations_silver.py")


def run_gold():
    run_script("gold/team_cost_summary.py")


# ── define the DAG ────────────────────────────────────────────
with DAG(
    dag_id="atlaspulse_pipeline",
    default_args=default_args,
    description="AtlasPulse — full pipeline: Glue ETL → Silver → Quality → Gold",
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["atlaspulse", "data-engineering", "delta-lake", "s3"],
) as dag:

    glue_etl = PythonOperator(
        task_id="glue_etl_aurora_to_s3",
        python_callable=run_glue_etl,
    )

    silver = PythonOperator(
        task_id="spark_silver_transform",
        python_callable=run_silver,
    )

    gold = PythonOperator(
        task_id="spark_gold_team_cost_summary",
        python_callable=run_gold,
    )

    quality = PythonOperator(
        task_id="validate_silver",
        python_callable=run_quality,
    )

    glue_etl >> silver >> quality >> gold
