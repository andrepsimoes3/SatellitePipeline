import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, when, trim, row_number, expr
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType
import click
from datetime import date
import glob


def find_latest_csv(input_csv=None):
    """
    Find the latest UN_OuterSpaceObjectsIndex CSV file.
    
    Args:
        input_csv (str): Specific CSV file path. If None, finds the most recent automatically.
    
    Returns:
        str: Path to the CSV file.
    """
    if input_csv and os.path.exists(input_csv):
        print(f"Using specified CSV file: {input_csv}")
        return input_csv
    
    # Search for UN_OuterSpaceObjectsIndex files
    pattern = "/opt/airflow/data/raw/UN_OuterSpaceObjectsIndex_*.csv"

    csv_files = glob.glob(pattern)
    
    if not csv_files:
        raise FileNotFoundError(f"No CSV files matching pattern '{pattern}' found in current directory")
    
    # Get the most recently modified file
    latest_csv = max(csv_files, key=lambda x: os.path.getmtime(x))
    print(f"Found latest CSV file: {os.path.basename(latest_csv)}")
    
    return latest_csv

def create_spark_session(app_name="SatelliteDataTransformation"):
    """
    Create a Spark session with appropriate configurations.
    
    Args:
        app_name (str): Name of the Spark application.
    
    Returns:
        SparkSession: A Spark session object.
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    return spark


def transform_satellite_data(input_csv, spark):
    """
    Transform satellite data using PySpark.
    
    Args:
        input_csv (str): Path to the input CSV file.
        spark (SparkSession): A Spark session object.
    
    Returns:
        df (pyspark.sql.DataFrame): A transformed PySpark DataFrame.
    """
    # Read CSV into Spark DataFrame
    print(f"Reading CSV from {input_csv}...")
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .csv(input_csv)
    
    print(f"Loaded {df.count()} records from CSV")
    
    # Define schema for cleaner data types
    # Trim whitespace from all string columns
    df = df.select([trim(col(c)).alias(c) if df.schema[c].dataType == StringType() else col(c) 
                    for c in df.columns])
    
    # Data quality transformations
    df = df.select(
        col("id"),
        col("name"),
        col("state"),
        expr("try_to_date(nullif(launchdate, ''), 'yyyy-MM-dd')").alias("launchdate"),
        col("unregistered"),
        col("status"),
        expr("try_to_date(nullif(decaydate, ''), 'yyyy-MM-dd')").alias("decaydate")
    )
    
    # Drop rows where id is null or empty (invalid records)
    df = df.filter(col("id").isNotNull() & (col("id") != ""))
    
    # Remove duplicates based on id
    df = df.dropDuplicates(["id"])
    
    print(f"After transformation and deduplication: {df.count()} records")
    
    # Add unique ID column starting at 1
    window_spec = Window.orderBy(col("id"))
    df = df.withColumn("row_id", row_number().over(window_spec))
    
    # Add active column: True if decaydate is null/empty, False if decaydate exists
    df = df.withColumn(
        "active",
        when(col("decaydate").isNull(), True).otherwise(False)
    )
    
    # Reorder columns to put row_id first and active at the end
    df = df.select(
        col("row_id"),
        col("id"),
        col("name"),
        col("state"),
        col("launchdate"),
        col("unregistered"),
        col("status"),
        col("decaydate"),
        col("active")
    )
    
    return df


def save_transformed_data(df, output_path, format_type="parquet"):
    """
    Save transformed data to file system.
    
    Args:
        df (pyspark.sql.DataFrame): The DataFrame to save.
        output_path (str): Path to save the data.
        format_type (str): Format to save in ('parquet' or 'csv').
    """
    print(f"Saving transformed data to {output_path} in {format_type} format...")
    
    # Remove existing output path if it exists
    if os.path.exists(output_path):
        import shutil
        shutil.rmtree(output_path)
    
    if format_type == "parquet":
        df.write.mode("overwrite").parquet(output_path)
    elif format_type == "csv":
        df.write.mode("overwrite").option("header", "true").csv(output_path)
    else:
        raise ValueError(f"Unsupported format: {format_type}")
    
    print(f"Data saved successfully to {output_path}")


@click.command()
@click.option('--input-csv', default=None, help='Specific CSV file to load (auto-detects if not provided)')
@click.option('--output-dir', default=None, help='Output directory path (default: auto-generated with timestamp)')
@click.option('--format', 'output_format', default='parquet', type=click.Choice(['parquet', 'csv']), 
              help='Output format for transformed data')
def main(input_csv, output_dir, output_format):
    """Transform satellite data using PySpark."""
    try:
        # Find the latest CSV file if not specified
        input_csv = find_latest_csv(input_csv)
        
        # Validate input file exists
        if not os.path.exists(input_csv):
            print(f"Error: Input file {input_csv} does not exist")
            return
        
        # Create Spark session
        print("Creating Spark session...")
        spark = create_spark_session()
        
        # Transform data
        print("Transforming satellite data...")
        df = transform_satellite_data(input_csv, spark)
        
        # Generate output path if not provided
        if output_dir is None:
            today = date.today()
            formatted_date = today.strftime("%m.%d.%Y")
            output_dir = output_dir = f"/opt/airflow/data/processed/transformed_satellites_{formatted_date}"
        
        # Save transformed data
        save_transformed_data(df, output_dir, output_format)
        
        # Show sample of transformed data
        print("\nSample of transformed data:")
        df.show(5, truncate=False)
        
        print(f"\nTransformation completed successfully!")
        print(f"Output saved to: {output_dir}")
        
        spark.stop()
    except Exception as e:
        print(f"Error during transformation: {e}")
        raise


if __name__ == '__main__':
    main()
