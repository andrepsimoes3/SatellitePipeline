import os
import pandas as pd
from sqlalchemy import create_engine, String, Date, Integer, Boolean
import click

DTYPE = {
    "row_id": Integer(),
    "id": String(50),
    "name": String(500),
    "state": String(100),
    "launchdate": Date(),
    "unregistered": String(50),
    "status": String(100),
    "decaydate": Date(),
    "active": Boolean(),
}

def load_parquet_to_postgres(
    parquet_path: str,
    pg_user: str,
    pg_pass: str,
    pg_host: str,
    pg_port: str,
    pg_db: str,
    table: str,
    if_exists: str,
):
    if not os.path.exists(parquet_path):
        raise FileNotFoundError(parquet_path)

    # Handle both single parquet file and directory with parquet files
    if os.path.isdir(parquet_path):
        df = pd.read_parquet(parquet_path)
    else:
        df = pd.read_parquet(parquet_path)
    df = df[df["id"].notna() & (df["id"] != "")]

    engine = create_engine(
        f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
    )

    df.to_sql(
        table,
        engine,
        if_exists=if_exists,
        index=False,
        dtype=DTYPE,
        method="multi",
        chunksize=1000,
    )


@click.command()
@click.option("--input-data", required=True)
@click.option("--pg-user", default="root")
@click.option("--pg-pass", default="root")
@click.option("--pg-host", default="pgdatabase")
@click.option("--pg-port", default="5432")
@click.option("--pg-db", default="satellite")
@click.option("--target-table", default="satellite_objects")
@click.option("--if-exists", default="replace")
def main(input_data, pg_user, pg_pass, pg_host, pg_port, pg_db, target_table, if_exists):
    load_parquet_to_postgres(
        input_data, pg_user, pg_pass, pg_host, pg_port, pg_db, target_table, if_exists
    )


if __name__ == "__main__":
    main()
