from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_DIR = "/opt/project"
PYTHON = "/opt/airflow/jobs-venv/bin/python"

COMMON_ENV = {
    "PYTHONPATH": PROJECT_DIR,
    "PYSPARK_PYTHON": PYTHON,
    "PYSPARK_DRIVER_PYTHON": PYTHON,
    "PYTHONUNBUFFERED": "1",
}

default_args = {
    "owner": "tracking-um",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="tracking_um_pipeline",
    description="Pipeline décisionnel Big Data Tracking-UM",
    default_args=default_args,
    start_date=datetime(2026, 1, 5, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=4),
    tags=["tracking-um", "big-data", "spark", "delta", "mlflow"],
) as dag:

    silver_batch = BashOperator(
        task_id="silver_batch",
        bash_command=f"{PYTHON} -m spark_jobs.silver_batch",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    gold_batch = BashOperator(
        task_id="gold_batch",
        bash_command=f"{PYTHON} -m spark_jobs.gold_batch",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    gold_speed = BashOperator(
        task_id="gold_speed",
        bash_command=f"{PYTHON} -m spark_jobs.gold_speed",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    gold_cube = BashOperator(
        task_id="gold_cube",
        bash_command=f"{PYTHON} -m spark_jobs.gold_cube",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    train_tti = BashOperator(
        task_id="train_tti",
        bash_command=f"{PYTHON} -m spark_jobs.train_tti",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    export_postgres = BashOperator(
        task_id="export_postgres_staging",
        bash_command=f"{PYTHON} -m spark_jobs.export_postgres",
        cwd=PROJECT_DIR,
        env=COMMON_ENV,
        append_env=True,
        execution_timeout=timedelta(hours=2),
        do_xcom_push=False,
    )

    silver_batch >> gold_batch >> gold_speed >> gold_cube
    gold_cube >> train_tti >> export_postgres
