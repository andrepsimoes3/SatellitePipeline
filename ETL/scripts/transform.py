"""
Satellite Data Transformation Script

Transforms raw extracted data into three structured tables:
1. satellites - Main table with international designator and unique ID
2. unoosa_details - UNOOSA satellite registration details
3. norad_gp_elements - NORAD GP element sets for active satellites
"""

import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, expr, row_number, when, lit, 
    monotonically_increasing_id, coalesce, to_timestamp
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, DateType, BooleanType, TimestampType
)
import click


def create_spark(app_name="SatelliteTransform"):
    """Create and return a SparkSession."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
    )


def transform_main_satellites_table(spark, unoosa_df, norad_df, output_dir):
    """
    Create the main satellites table with unique IDs and international designators.
    
    Combines international designators from both UNOOSA and NORAD data sources.
    """
    print("Creating main satellites table...", flush=True)
    
    # Get unique international designators from UNOOSA
    unoosa_ids = unoosa_df.select(
        col("id").alias("international_designator")
    ).filter(col("international_designator").isNotNull() & (col("international_designator") != ""))
    
    # Get unique international designators from NORAD (object_id field)
    norad_ids = norad_df.select(
        col("object_id").alias("international_designator")
    ).filter(col("international_designator").isNotNull() & (col("international_designator") != ""))
    
    # Union and deduplicate
    all_ids = unoosa_ids.union(norad_ids).distinct()
    
    # Add sequential unique ID starting at 1
    w = Window.orderBy("international_designator")
    satellites_df = all_ids.withColumn("satellite_id", row_number().over(w))
    
    # Reorder columns
    satellites_df = satellites_df.select("satellite_id", "international_designator")
    
    print(f"✓ Main satellites table: {satellites_df.count()} unique satellites", flush=True)
    
    # Write to parquet
    output_path = os.path.join(output_dir, "satellites")
    if os.path.exists(output_path):
        shutil.rmtree(output_path)
    satellites_df.write.mode("overwrite").parquet(output_path)
    
    return satellites_df


def transform_unoosa_data(spark, input_csv, output_dir, satellites_df):
    """
    Transform UNOOSA data with reference to main satellites table.
    """
    print("Transforming UNOOSA data...", flush=True)
    
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_csv)
    )
    
    # Trim whitespace from all columns
    df = df.select([trim(col(c)).alias(c) for c in df.columns])
    
    # Parse and transform columns
    df = df.select(
        col("id").alias("international_designator"),
        col("name"),
        col("state"),
        expr("try_to_date(nullif(launchdate, ''), 'yyyy-MM-dd')").alias("launch_date"),
        col("unregistered"),
        col("status"),
        expr("try_to_date(nullif(decaydate, ''), 'yyyy-MM-dd')").alias("decay_date"),
    )
    
    # Filter out records without valid international designator
    df = df.filter(col("international_designator").isNotNull() & (col("international_designator") != ""))
    
    # Remove duplicates (keep first occurrence)
    df = df.dropDuplicates(["international_designator"])
    
    # Join with main satellites table to get satellite_id
    df = df.join(
        satellites_df.select("satellite_id", "international_designator"),
        on="international_designator",
        how="left"
    )
    
    # Add active flag based on decay date
    df = df.withColumn(
        "is_active",
        when(col("decay_date").isNull(), True).otherwise(False)
    )
    
    # Add row_id for this table
    w = Window.orderBy("satellite_id")
    df = df.withColumn("unoosa_id", row_number().over(w))
    
    # Final column selection and ordering
    df = df.select(
        "unoosa_id",
        "satellite_id",
        "international_designator",
        "name",
        "state",
        "launch_date",
        "unregistered",
        "status",
        "decay_date",
        "is_active"
    )
    
    print(f"✓ UNOOSA details table: {df.count()} records", flush=True)
    
    # Write to parquet
    output_path = os.path.join(output_dir, "unoosa_details")
    if os.path.exists(output_path):
        shutil.rmtree(output_path)
    df.write.mode("overwrite").parquet(output_path)
    
    return df


def transform_norad_data(spark, input_csv, output_dir, satellites_df):
    """
    Transform NORAD GP element sets data with reference to main satellites table.
    Only includes active satellites.
    """
    print("Transforming NORAD GP data...", flush=True)
    
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_csv)
    )
    
    # Trim whitespace from all columns
    df = df.select([trim(col(c)).alias(c) for c in df.columns])
    
    # Rename object_id to international_designator for consistency
    df = df.withColumnRenamed("object_id", "international_designator")
    
    # Filter only records with valid international designator
    df = df.filter(
        col("international_designator").isNotNull() & 
        (col("international_designator") != "")
    )
    
    # Join with main satellites table to get satellite_id
    df = df.join(
        satellites_df.select("satellite_id", "international_designator"),
        on="international_designator",
        how="left"
    )
    
    # Parse numeric columns
    numeric_columns = [
        "mean_motion", "eccentricity", "inclination", "ra_of_asc_node",
        "arg_of_pericenter", "mean_anomaly", "mean_motion_dot", 
        "mean_motion_ddot", "bstar", "apoapsis", "periapsis", "period"
    ]
    
    for col_name in numeric_columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(DoubleType()))
    
    # Parse integer columns
    int_columns = ["norad_cat_id", "element_set_no", "rev_at_epoch", "gp_id"]
    for col_name in int_columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(IntegerType()))
    
    # Parse epoch as timestamp
    df = df.withColumn(
        "epoch",
        to_timestamp(col("epoch"))
    )
    
    # Add row_id for this table
    w = Window.orderBy("satellite_id", "norad_cat_id")
    df = df.withColumn("gp_element_id", row_number().over(w))
    
    # Final column selection
    df = df.select(
        "gp_element_id",
        "satellite_id",
        "international_designator",
        "object_name",
        "norad_cat_id",
        "object_type",
        "classification_type",
        "epoch",
        "element_set_no",
        "mean_motion",
        "eccentricity",
        "inclination",
        "ra_of_asc_node",
        "arg_of_pericenter",
        "mean_anomaly",
        "mean_motion_dot",
        "mean_motion_ddot",
        "bstar",
        "rev_at_epoch",
        "apoapsis",
        "periapsis",
        "period",
        "center_name",
        "ref_frame",
        "tle_line0",
        "tle_line1",
        "tle_line2"
    )
    
    print(f"✓ NORAD GP elements table: {df.count()} records", flush=True)
    
    # Write to parquet
    output_path = os.path.join(output_dir, "norad_gp_elements")
    if os.path.exists(output_path):
        shutil.rmtree(output_path)
    df.write.mode("overwrite").parquet(output_path)
    
    return df


def transform_all_data(unoosa_csv, norad_csv, output_dir):
    """
    Main transformation function that creates all three tables.
    """
    spark = create_spark()
    
    try:
        # Ensure output directory exists
        os.makedirs(output_dir, exist_ok=True)
        
        # First, read raw data to create the main satellites table
        print("Reading raw data files...", flush=True)
        
        unoosa_raw = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(unoosa_csv)
        )
        unoosa_raw = unoosa_raw.select([trim(col(c)).alias(c) for c in unoosa_raw.columns])
        
        norad_raw = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(norad_csv)
        )
        norad_raw = norad_raw.select([trim(col(c)).alias(c) for c in norad_raw.columns])
        
        # 1. Create main satellites table (must be first to generate IDs)
        satellites_df = transform_main_satellites_table(
            spark, unoosa_raw, norad_raw, output_dir
        )
        
        # Cache the satellites dataframe as it's used in multiple joins
        satellites_df.cache()
        
        # 2. Transform UNOOSA data
        transform_unoosa_data(spark, unoosa_csv, output_dir, satellites_df)
        
        # 3. Transform NORAD data
        transform_norad_data(spark, norad_csv, output_dir, satellites_df)
        
        # Unpersist cached dataframe
        satellites_df.unpersist()
        
        print(f"\n✓ All transformations complete. Output: {output_dir}", flush=True)
        
    finally:
        spark.stop()
    
    return output_dir


@click.command()
@click.option("--unoosa-csv", required=True, help="Path to UNOOSA CSV file")
@click.option("--norad-csv", required=True, help="Path to NORAD GP CSV file")
@click.option("--output-dir", required=True, help="Output directory for parquet files")
def main(unoosa_csv, norad_csv, output_dir):
    """Transform satellite data from multiple sources into three structured tables."""
    transform_all_data(unoosa_csv, norad_csv, output_dir)


if __name__ == "__main__":
    main()
