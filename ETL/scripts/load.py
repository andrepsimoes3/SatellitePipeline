import pandas as pd
from sqlalchemy import create_engine, String, Date, Integer, Boolean
import os
import click


# Define schema types for satellite objects table
SATELLITE_DTYPE = {
    "row_id": Integer(),
    "id": String(50),
    "name": String(500),
    "state": String(100),
    "launchdate": Date(),
    "unregistered": String(50),
    "status": String(100),
    "decaydate": Date(),
    "active": Boolean()
}


def read_transformed_data(input_path, data_format='parquet'):
    """
    Read transformed data from file system.
    
    Args:
        input_path (str): Path to the transformed data.
        data_format (str): Format of the data ('parquet' or 'csv').
    
    Returns:
        df (pd.DataFrame): The loaded DataFrame.
    """
    print(f"Reading transformed data from {input_path}...")
    
    if data_format == 'parquet':
        # Handle parquet directory output from Spark
        if os.path.isdir(input_path):
            # Spark outputs parquet as directory with part files
            df = pd.read_parquet(input_path)
        else:
            df = pd.read_parquet(input_path)
    elif data_format == 'csv':
        # Handle CSV directory output from Spark
        if os.path.isdir(input_path):
            # Read all CSV files from directory
            df = pd.concat([pd.read_csv(os.path.join(input_path, f)) 
                           for f in os.listdir(input_path) if f.endswith('.csv')],
                          ignore_index=True)
        else:
            df = pd.read_csv(input_path)
    else:
        raise ValueError(f"Unsupported format: {data_format}")
    
    print(f"Loaded {len(df)} records from transformed data")
    return df


def validate_dataframe(df):
    """
    Validate the DataFrame before loading to database.
    
    Args:
        df (pd.DataFrame): The DataFrame to validate.
    
    Returns:
        bool: True if validation passes.
    """
    print("\nValidating data...")
    
    # Check for required columns
    required_columns = ['id', 'name', 'state', 'launchdate', 'unregistered', 'status', 'decaydate']
    missing_columns = [col for col in required_columns if col not in df.columns]
    
    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")
    
    # Check for null IDs
    null_ids = df[df['id'].isna()].shape[0]
    if null_ids > 0:
        print(f"Warning: Found {null_ids} records with null IDs. These will be skipped.")
        df = df[df['id'].notna()]
    
    # Check for empty strings in ID
    empty_ids = df[df['id'] == ''].shape[0]
    if empty_ids > 0:
        print(f"Warning: Found {empty_ids} records with empty IDs. These will be skipped.")
        df = df[df['id'] != '']
    
    print(f"Validation complete. Ready to load {len(df)} records.")
    return df


def create_database_connection(pg_user, pg_pass, pg_host, pg_port, pg_db):
    """
    Create a SQLAlchemy engine for PostgreSQL.
    
    Args:
        pg_user (str): PostgreSQL username.
        pg_pass (str): PostgreSQL password.
        pg_host (str): PostgreSQL host.
        pg_port (str): PostgreSQL port.
        pg_db (str): PostgreSQL database name.
    
    Returns:
        engine: SQLAlchemy engine object.
    """
    connection_string = f'postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}'
    
    print(f"Connecting to PostgreSQL at {pg_host}:{pg_port}/{pg_db}...")
    engine = create_engine(connection_string, echo=False)
    
    # Test connection
    try:
        with engine.connect() as conn:
            conn.execute("SELECT 1")
        print("Database connection successful!")
    except Exception as e:
        print(f"Failed to connect to database: {e}")
        raise
    
    return engine


def ingest_to_postgres(df, engine, target_table='satellite_objects', chunksize=1000, dtype=None, if_exists='replace'):
    """
    Ingest a DataFrame into PostgreSQL with defined schema.
    
    Args:
        df (pd.DataFrame): The DataFrame to ingest.
        engine: SQLAlchemy engine connected to PostgreSQL.
        target_table (str): The target table name.
        chunksize (int): Chunk size for ingestion.
        dtype (dict): Dictionary mapping column names to SQLAlchemy types.
        if_exists (str): How to behave if table exists ('replace', 'append', 'fail').
    """
    if dtype is None:
        dtype = SATELLITE_DTYPE
    
    print(f"\nIngesting {len(df)} records to table '{target_table}'...")
    print(f"Using if_exists='{if_exists}' strategy")
    
    try:
        df.to_sql(
            name=target_table,
            con=engine,
            if_exists=if_exists,
            index=False,
            dtype=dtype,
            chunksize=chunksize,
            method='multi'  # Faster bulk insert
        )
        print(f"Successfully ingested {len(df)} records to {target_table}")
    except Exception as e:
        print(f"Error during ingestion: {e}")
        raise


@click.command()
@click.option('--input-data', required=True, help='Path to transformed data (from transform step)')
@click.option('--data-format', default='parquet', type=click.Choice(['parquet', 'csv']), 
              help='Format of the transformed data')
@click.option('--pg-user', default='root', help='PostgreSQL username')
@click.option('--pg-pass', default='root', help='PostgreSQL password')
@click.option('--pg-host', default='localhost', help='PostgreSQL host')
@click.option('--pg-port', default='5432', help='PostgreSQL port')
@click.option('--pg-db', default='satellite', help='PostgreSQL database name')
@click.option('--target-table', default='satellite_objects', help='Target table name')
@click.option('--chunksize', default=1000, type=int, help='Chunk size for database ingestion')
@click.option('--if-exists', default='replace', type=click.Choice(['replace', 'append', 'fail']),
              help='How to behave if table exists')
def main(input_data, data_format, pg_user, pg_pass, pg_host, pg_port, pg_db, target_table, chunksize, if_exists):
    """Load transformed satellite data from Parquet/CSV and ingest to PostgreSQL."""
    try:
        # Validate input path exists
        if not os.path.exists(input_data):
            print(f"Error: Input data path {input_data} does not exist")
            return
        
        # Read transformed data
        df = read_transformed_data(input_data, data_format)
        
        # Validate data
        df = validate_dataframe(df)
        
        if len(df) == 0:
            print("No valid records to load. Exiting.")
            return
        
        # Create database connection
        engine = create_database_connection(pg_user, pg_pass, pg_host, pg_port, pg_db)
        
        # Ingest to PostgreSQL
        ingest_to_postgres(df, engine, target_table, chunksize, dtype=SATELLITE_DTYPE, if_exists=if_exists)
        
        print(f"\nData loading completed successfully!")
        print(f"Loaded into table: {target_table}")
        
    except Exception as e:
        print(f"Error during data loading: {e}")
        raise


if __name__ == '__main__':
    main()
