import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, expr, row_number, when
from pyspark.sql.window import Window
import click

def create_spark(app_name="SatelliteTransform"):
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def transform_csv_to_parquet(input_csv, output_dir):
    spark = create_spark()

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_csv)
    )

    df = df.select([trim(col(c)).alias(c) for c in df.columns])

    df = df.select(
        col("id"),
        col("name"),
        col("state"),
        expr("try_to_date(nullif(launchdate, ''), 'yyyy-MM-dd')").alias("launchdate"),
        col("unregistered"),
        col("status"),
        expr("try_to_date(nullif(decaydate, ''), 'yyyy-MM-dd')").alias("decaydate"),
    )

    df = df.filter(col("id").isNotNull() & (col("id") != ""))
    df = df.dropDuplicates(["id"])

    w = Window.orderBy("id")
    df = df.withColumn("row_id", row_number().over(w))

    df = df.withColumn(
        "active",
        when(col("decaydate").isNull(), True).otherwise(False)
    )

    df = df.select(
        "row_id", "id", "name", "state",
        "launchdate", "unregistered",
        "status", "decaydate", "active"
    )

    if os.path.exists(output_dir):
        import shutil
        shutil.rmtree(output_dir)

    df.write.mode("overwrite").parquet(output_dir)
    spark.stop()

    return output_dir


@click.command()
@click.option("--input-csv", required=True)
@click.option("--output-dir", required=True)
def main(input_csv, output_dir):
    transform_csv_to_parquet(input_csv, output_dir)


if __name__ == "__main__":
    main()
