from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

PROJECT_ROOT = "/opt/airflow"
SCRIPTS_DIR = f"{PROJECT_ROOT}/ETL/scripts"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "depends_on_past": False,
}

with DAG(
    dag_id="satellite_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@weekly",
    catchup=False,
    tags=["satellite", "etl"],
) as dag:

    extract = BashOperator(
        task_id="extract_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/extraction.py "
            "--batch-size 15 "
            "--max-loops 2000 "
            "--output /opt/airflow/data/raw/UN_OuterSpaceObjectsIndex_{{ ds | replace('-', '.') }}.csv"
        ),
        execution_timeout=timedelta(minutes=60),  # allows long extraction
    )

    transform = BashOperator(
        task_id="transform_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/transform.py "
            "--input-csv /opt/airflow/data/raw/UN_OuterSpaceObjectsIndex_{{ ds | replace('-', '.') }}.csv "
            "--output-dir /opt/airflow/data/processed/transformed_satellites_{{ ds | replace('-', '.') }}"
        ),
    )

    load = BashOperator(
        task_id="load_to_postgres",
        bash_command=(
            f"python {SCRIPTS_DIR}/load.py "
            "--input-data /opt/airflow/data/processed/transformed_satellites_{{ ds | replace('-', '.') }} "
            "--pg-user root "
            "--pg-pass root "
            "--pg-host pgdatabase "
            "--pg-port 5432 "
            "--pg-db satellite "
            "--target-table satellite_objects "
            "--if-exists replace"
        ),
    )

    extract >> transform >> load
