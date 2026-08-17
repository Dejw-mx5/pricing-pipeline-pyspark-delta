"""
Bronze layer — raw ingestion.

Reads CSV files from data/landing/ and writes them as Delta tables
into lake/bronze/. Data is stored as-is — no transformations, no
business logic. Bronze is the single source of truth for raw data.

In Databricks this would read from ADLS / S3 instead of local paths.
"""
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

ROOT  = os.path.join(os.path.dirname(__file__), "..", "..")
LANDING = os.path.join(ROOT, "data", "landing")
BRONZE  = os.path.join(ROOT, "lake", "bronze")


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("bronze_ingest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def ingest_products(spark: SparkSession) -> None:
    """
    Read all product CSVs from landing and APPEND to the bronze Delta table.
    Bronze keeps everything — no deletes, no deduplication.
    """
    df = spark.read.csv(
        os.path.join(LANDING, "products_*.csv"),
        header=True,
        inferSchema=True
    )

    df.write \
      .format("delta") \
      .mode("append") \
      .save(os.path.join(BRONZE, "products"))

    print(f"[bronze] products ingested: {df.count()} rows")


def ingest_prices(spark: SparkSession) -> None:
    """
    Read all price CSVs from landing and APPEND to the bronze Delta table.
    """
    df = spark.read.csv(
        os.path.join(LANDING, "prices_*.csv"),
        header=True,
        inferSchema=True
    )

    df.write \
      .format("delta") \
      .mode("append") \
      .save(os.path.join(BRONZE, "prices"))

    print(f"[bronze] prices ingested: {df.count()} rows")


if __name__ == "__main__":
    spark = get_spark()
    ingest_products(spark)
    ingest_prices(spark)
    spark.stop()
