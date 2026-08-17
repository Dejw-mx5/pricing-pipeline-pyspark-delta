"""
Silver layer — clean and deduplicate.

Reads from Bronze Delta tables, applies:
  - type casting
  - column renaming to business names
  - deduplication (products: keep one row per product_id + file_date)
  - basic validation (drop nulls on key columns, drop negative prices)

Writes clean Delta tables to lake/silver/.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

ROOT   = os.path.join(os.path.dirname(__file__), "..", "..")
BRONZE = os.path.join(ROOT, "lake", "bronze")
SILVER = os.path.join(ROOT, "lake", "silver")


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("silver_transform")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def transform_products(spark: SparkSession) -> None:
    """
    Clean products:
    - cast cost to decimal
    - rename cost → unit_cost
    - deduplicate: keep one row per (product_id, file_date)
    - drop nulls on key columns
    """
    bronze_df = spark.read.format("delta").load(os.path.join(BRONZE, "products"))
    bronze_df.createOrReplaceTempView("bronze_products")

    clean_df = spark.sql("""
        WITH ranked AS (
            SELECT
                CAST(product_id   AS INT)            AS product_id,
                product_name,
                category,
                CAST(cost         AS DECIMAL(12, 2)) AS unit_cost,
                file_date,
                ROW_NUMBER() OVER (
                    PARTITION BY product_id, file_date
                    ORDER BY product_id
                ) AS rn
            FROM bronze_products
            WHERE product_id IS NOT NULL
              AND cost > 0
        )
        SELECT product_id, product_name, category, unit_cost, file_date
        FROM ranked
        WHERE rn = 1
    """)

    clean_df.write \
            .format("delta") \
            .mode("overwrite") \
            .save(os.path.join(SILVER, "products"))

    print(f"[silver] products written: {clean_df.count()} rows")


def transform_prices(spark: SparkSession) -> None:
    """
    Clean competitor prices:
    - cast price to decimal
    - drop rows where price <= 0 or product_id is null
    - deduplicate on (product_id, competitor, captured_at)
    - incremental merge: skip rows already in silver
    """
    bronze_df = spark.read.format("delta").load(os.path.join(BRONZE, "prices"))
    bronze_df.createOrReplaceTempView("bronze_prices")

    clean_df = spark.sql("""
        SELECT DISTINCT
            CAST(product_id   AS INT)            AS product_id,
            competitor,
            CAST(price        AS DECIMAL(12, 2)) AS price,
            captured_at,
            file_date
        FROM bronze_prices
        WHERE product_id IS NOT NULL
          AND price > 0
    """)

    silver_path = os.path.join(SILVER, "prices")

    if DeltaTable.isDeltaTable(spark, silver_path):
        silver_table = DeltaTable.forPath(spark, silver_path)
        silver_table.alias("t").merge(
            clean_df.alias("s"),
            """
            t.product_id  = s.product_id  AND
            t.competitor  = s.competitor  AND
            t.captured_at = s.captured_at
            """
        ).whenNotMatchedInsertAll().execute()
    else:
        clean_df.write.format("delta").mode("overwrite").save(silver_path)

    final_count = spark.read.format("delta").load(silver_path).count()
    print(f"[silver] prices total after merge: {final_count} rows")


if __name__ == "__main__":
    spark = get_spark()
    transform_products(spark)
    transform_prices(spark)
    spark.stop()
