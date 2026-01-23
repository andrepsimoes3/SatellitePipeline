"""
Satellite ETL Pipeline DAG

This DAG extracts satellite data from two sources:
1. UNOOSA (United Nations Office for Outer Space Affairs) - satellite registration data
2. NORAD (via Celestrak) - GP element sets for active satellites

The data is transformed into three tables:
1. satellites - Main table with unique ID and international designator
2. unoosa_details - UNOOSA registration details
3. norad_gp_elements - Current orbital elements for active satellites

All tables are loaded into PostgreSQL.
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

PROJECT_ROOT = "/opt/airflow"
SCRIPTS_DIR = f"{PROJECT_ROOT}/ETL/scripts"
RAW_DATA_DIR = f"{PROJECT_ROOT}/data/raw"
PROCESSED_DATA_DIR = f"{PROJECT_ROOT}/data/processed"

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}

with DAG(
    dag_id="satellite_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@weekly",
    catchup=False,
    tags=["satellite", "etl", "unoosa", "norad"],
    doc_md=__doc__,
) as dag:

    # ==================== EXTRACTION TASKS ====================
    
    extract_unoosa = BashOperator(
        task_id="extract_unoosa_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/extraction_unoosa.py "
            "--batch-size 15 "
            "--max-loops 2000 "
            f"--output {RAW_DATA_DIR}/UN_OuterSpaceObjectsIndex_{{{{ ds | replace('-', '.') }}}}.csv"
        ),
        execution_timeout=timedelta(minutes=60),
        doc="Extract satellite registration data from UNOOSA",
    )

    extract_norad = BashOperator(
        task_id="extract_norad_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/extraction_norad.py "
            "--group active "
            "--max-attempts 3 "
            f"--output {RAW_DATA_DIR}/NORAD_GP_Elements_{{{{ ds | replace('-', '.') }}}}.csv"
        ),
        execution_timeout=timedelta(minutes=30),
        doc="Extract current GP element sets from NORAD/Celestrak for active satellites",
    )

    # ==================== TRANSFORMATION TASK ====================
    
    transform = BashOperator(
        task_id="transform_data",
        bash_command=(
            f"python {SCRIPTS_DIR}/transform.py "
            f"--unoosa-csv {RAW_DATA_DIR}/UN_OuterSpaceObjectsIndex_{{{{ ds | replace('-', '.') }}}}.csv "
            f"--norad-csv {RAW_DATA_DIR}/NORAD_GP_Elements_{{{{ ds | replace('-', '.') }}}}.csv "
            f"--output-dir {PROCESSED_DATA_DIR}/transformed_satellites_{{{{ ds | replace('-', '.') }}}}"
        ),
        execution_timeout=timedelta(minutes=30),
        doc="Transform raw data into three structured tables using PySpark",
    )

    # ==================== LOADING TASK ====================
    
    load = BashOperator(
        task_id="load_to_postgres",
        bash_command=(
            f"python {SCRIPTS_DIR}/load.py "
            f"--input-dir {PROCESSED_DATA_DIR}/transformed_satellites_{{{{ ds | replace('-', '.') }}}} "
            "--pg-user root "
            "--pg-pass root "
            "--pg-host pgdatabase "
            "--pg-port 5432 "
            "--pg-db satellite "
            "--if-exists replace"
        ),
        execution_timeout=timedelta(minutes=15),
        doc="Load all three tables into PostgreSQL database",
    )

    # ==================== DAG DEPENDENCIES ====================
    # Both extractions run in parallel, then transform, then load
    [extract_unoosa, extract_norad] >> transform >> load
