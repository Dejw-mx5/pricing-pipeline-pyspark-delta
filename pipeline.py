"""
Full pipeline runner — Bronze → Silver → Gold.

Usage:
    python pipeline.py

Runs all three layers in sequence using a single shared SparkSession.
In Databricks this would be a Workflow with three tasks chained together.
"""
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

from spark.bronze.ingest      import ingest_products, ingest_prices
from spark.silver.transform   import transform_products, transform_prices
from spark.gold.price_position import build_dim_product, build_fct_price_position

ROOT = os.path.dirname(__file__)


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("pricing_pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # use more threads locally to simulate parallelism
        .master("local[4]")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


if __name__ == "__main__":
    spark = get_spark()

    print("=" * 50)
    print("BRONZE — raw ingestion")
    print("=" * 50)
    ingest_products(spark)
    ingest_prices(spark)

    print("\n" + "=" * 50)
    print("SILVER — clean and deduplicate")
    print("=" * 50)
    transform_products(spark)
    transform_prices(spark)

    print("\n" + "=" * 50)
    print("GOLD — business logic")
    print("=" * 50)
    build_dim_product(spark)
    build_fct_price_position(spark)

    print("\nPipeline complete.")
    spark.stop()
