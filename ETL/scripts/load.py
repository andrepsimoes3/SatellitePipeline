"""
Satellite Data Loading Script

Loads transformed parquet data into PostgreSQL database.
Handles three tables:
1. satellites - Main table with international designator and unique ID
2. unoosa_details - UNOOSA satellite registration details  
3. norad_gp_elements - NORAD GP element sets for active satellites
"""

import os
import pandas as pd
from sqlalchemy import create_engine, String, Date, Integer, Boolean, Float, DateTime, Text
import click

# Data type mappings for each table
SATELLITES_DTYPE = {
    "satellite_id": Integer(),
    "international_designator": String(50),
}

UNOOSA_DTYPE = {
    "unoosa_id": Integer(),
    "satellite_id": Integer(),
    "international_designator": String(50),
    "name": String(500),
    "state": String(100),
    "launch_date": Date(),
    "unregistered": String(50),
    "status": String(100),
    "decay_date": Date(),
    "is_active": Boolean(),
}

NORAD_GP_DTYPE = {
    "gp_element_id": Integer(),
    "satellite_id": Integer(),
    "international_designator": String(50),
    "object_name": String(200),
    "norad_cat_id": Integer(),
    "object_type": String(50),
    "classification_type": String(20),
    "epoch": DateTime(),
    "element_set_no": Integer(),
    "mean_motion": Float(),
    "eccentricity": Float(),
    "inclination": Float(),
    "ra_of_asc_node": Float(),
    "arg_of_pericenter": Float(),
    "mean_anomaly": Float(),
    "mean_motion_dot": Float(),
    "mean_motion_ddot": Float(),
    "bstar": Float(),
    "rev_at_epoch": Integer(),
    "apoapsis": Float(),
    "periapsis": Float(),
    "period": Float(),
    "center_name": String(50),
    "ref_frame": String(50),
    "tle_line0": Text(),
    "tle_line1": Text(),
    "tle_line2": Text(),
}


def get_db_engine(pg_user, pg_pass, pg_host, pg_port, pg_db):
    """Create and return SQLAlchemy engine."""
    return create_engine(
        f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
    )


def load_parquet_to_table(
    parquet_path: str,
    engine,
    table_name: str,
    dtype: dict,
    if_exists: str = "replace",
):
    """
    Load a parquet file/directory into a PostgreSQL table.
    
    Args:
        parquet_path: Path to parquet file or directory
        engine: SQLAlchemy engine
        table_name: Target table name
        dtype: Column data types dictionary
        if_exists: How to handle existing table ('replace', 'append', 'fail')
    """
    if not os.path.exists(parquet_path):
        raise FileNotFoundError(f"Parquet path not found: {parquet_path}")
    
    # Read parquet (handles both files and directories)
    df = pd.read_parquet(parquet_path)
    
    # Filter only columns that exist in both dataframe and dtype mapping
    available_columns = [col for col in dtype.keys() if col in df.columns]
    df = df[available_columns]
    
    # Filter dtype to only include columns that exist in dataframe
    filtered_dtype = {k: v for k, v in dtype.items() if k in df.columns}
    
    print(f"Loading {len(df)} records into {table_name}...", flush=True)
    
    df.to_sql(
        table_name,
        engine,
        if_exists=if_exists,
        index=False,
        dtype=filtered_dtype,
        method="multi",
        chunksize=1000,
    )
    
    print(f"✓ Successfully loaded {len(df)} records into {table_name}", flush=True)
    return len(df)


def load_all_tables(
    input_dir: str,
    pg_user: str,
    pg_pass: str,
    pg_host: str,
    pg_port: str,
    pg_db: str,
    if_exists: str = "replace",
):
    """
    Load all three tables from transformed parquet data.
    
    Args:
        input_dir: Directory containing transformed parquet subdirectories
        pg_user, pg_pass, pg_host, pg_port, pg_db: Database credentials
        if_exists: How to handle existing tables
    """
    engine = get_db_engine(pg_user, pg_pass, pg_host, pg_port, pg_db)
    
    tables_config = [
        {
            "subdir": "satellites",
            "table_name": "satellites",
            "dtype": SATELLITES_DTYPE,
        },
        {
            "subdir": "unoosa_details",
            "table_name": "unoosa_details",
            "dtype": UNOOSA_DTYPE,
        },
        {
            "subdir": "norad_gp_elements",
            "table_name": "norad_gp_elements",
            "dtype": NORAD_GP_DTYPE,
        },
    ]
    
    total_records = 0
    
    for config in tables_config:
        parquet_path = os.path.join(input_dir, config["subdir"])
        
        if not os.path.exists(parquet_path):
            print(f"⚠ Skipping {config['table_name']}: path not found ({parquet_path})", flush=True)
            continue
        
        records = load_parquet_to_table(
            parquet_path=parquet_path,
            engine=engine,
            table_name=config["table_name"],
            dtype=config["dtype"],
            if_exists=if_exists,
        )
        total_records += records
    
    print(f"\n✓ All tables loaded. Total records: {total_records}", flush=True)
    return total_records


@click.command()
@click.option("--input-dir", required=True, help="Directory containing transformed parquet data")
@click.option("--pg-user", default="root", help="PostgreSQL user")
@click.option("--pg-pass", default="root", help="PostgreSQL password")
@click.option("--pg-host", default="pgdatabase", help="PostgreSQL host")
@click.option("--pg-port", default="5432", help="PostgreSQL port")
@click.option("--pg-db", default="satellite", help="PostgreSQL database name")
@click.option("--if-exists", default="replace", help="How to handle existing tables")
def main(input_dir, pg_user, pg_pass, pg_host, pg_port, pg_db, if_exists):
    """Load transformed satellite data into PostgreSQL database."""
    load_all_tables(
        input_dir=input_dir,
        pg_user=pg_user,
        pg_pass=pg_pass,
        pg_host=pg_host,
        pg_port=pg_port,
        pg_db=pg_db,
        if_exists=if_exists,
    )


if __name__ == "__main__":
    main()
