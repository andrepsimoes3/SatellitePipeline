from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

# Base paths inside the Airflow container
PROJECT_ROOT = "/opt/airflow"
SCRIPTS_DIR = f"{PROJECT_ROOT}/ETL/scripts"
DATA_DIR = "/opt/airflow/data"

default_args = {
    "owner": "airflow",
    "retries": 1,
}

with DAG(
    dag_id="satellite_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@weekly",
    catchup=False,
    tags=["satellite", "etl"],
) as dag:

    extract = BashOperator(
        task_id="extract_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/extraction.py "
            "--batch-size 15 "
            "--max-loops 2000"
        ),
    )

    manage_files = BashOperator(
        task_id="file_manager",
        bash_command=(
            f"python {SCRIPTS_DIR}/file_manager.py "
            "--output-dir . "
            "--max-files 2"
        ),
    )

    transform = BashOperator(
        task_id="transform_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/transform.py "
            "--format parquet"
        ),
    )

    load = BashOperator(
        task_id="load_to_postgres",
        bash_command=(
            f"python {SCRIPTS_DIR}/load.py "
            "--input-data ./transformed_satellites_{{ ds | replace('-', '.') }} "
            "--data-format parquet "
            "--pg-user airflow "
            "--pg-pass airflow "
            "--pg-host postgres "
            "--pg-port 5432 "
            "--pg-db airflow "
            "--target-table satellite_objects "
            "--if-exists replace"
        ),
    )

    extract >> manage_files >> transform >> load
