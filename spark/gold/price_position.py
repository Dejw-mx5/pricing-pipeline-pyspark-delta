"""
Gold layer — business-ready price position analysis.

Reads from Silver Delta tables and builds:
  1. dim_product        — current product dimension (latest cost per product)
  2. fct_price_position — our cost vs competitor market per product
"""
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

ROOT   = os.path.join(os.path.dirname(__file__), "..", "..")
SILVER = os.path.join(ROOT, "lake", "silver")
GOLD   = os.path.join(ROOT, "lake", "gold")


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("gold_price_position")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def build_dim_product(spark: SparkSession) -> None:
    """One row per product at its latest cost — ROW_NUMBER picks the most recent file_date."""
    spark.read.format("delta") \
              .load(os.path.join(SILVER, "products")) \
              .createOrReplaceTempView("silver_products")

    dim_product = spark.sql("""
        WITH latest AS (
            SELECT
                product_id,
                product_name,
                category,
                unit_cost,
                file_date,
                ROW_NUMBER() OVER (
                    PARTITION BY product_id
                    ORDER BY file_date DESC      -- latest file_date = current version
                ) AS rn
            FROM silver_products
        )
        SELECT product_id, product_name, category, unit_cost, file_date AS cost_effective_from
        FROM latest
        WHERE rn = 1
    """)

    dim_product.write \
               .format("delta") \
               .mode("overwrite") \
               .save(os.path.join(GOLD, "dim_product"))

    print(f"[gold] dim_product written: {dim_product.count()} rows")


def build_fct_price_position(spark: SparkSession) -> None:
    """
    Our cost vs competitor market per product.
    price_index = unit_cost / avg competitor price (below 1.0 = we're cheaper than market).
    RANK used instead of ROW_NUMBER to handle tied cheapest prices correctly.
    """
    spark.read.format("delta") \
              .load(os.path.join(GOLD, "dim_product")) \
              .createOrReplaceTempView("dim_product")

    spark.read.format("delta") \
              .load(os.path.join(SILVER, "prices")) \
              .createOrReplaceTempView("silver_prices")

    fct = spark.sql("""
        WITH competitor_agg AS (
            SELECT
                product_id,
                MIN(price)   AS competitor_min_price,
                AVG(price)   AS competitor_avg_price,
                MAX(price)   AS competitor_max_price,
                COUNT(*)     AS observation_count
            FROM silver_prices
            GROUP BY product_id
        ),
        cheapest_competitor AS (
            SELECT
                product_id,
                competitor,
                price        AS cheapest_price,
                RANK() OVER (
                    PARTITION BY product_id
                    ORDER BY price ASC
                ) AS price_rank
            FROM silver_prices
        )
        SELECT
            p.product_id,
            p.product_name,
            p.category,
            p.unit_cost,
            a.competitor_min_price,
            ROUND(a.competitor_avg_price, 2)          AS competitor_avg_price,
            a.competitor_max_price,
            a.observation_count,
            ROUND(p.unit_cost / NULLIF(a.competitor_avg_price, 0), 3) AS price_index,
            c.competitor                              AS cheapest_competitor,
            c.cheapest_price
        FROM dim_product p
        LEFT JOIN competitor_agg      a ON a.product_id = p.product_id
        LEFT JOIN cheapest_competitor c ON c.product_id = p.product_id
                                       AND c.price_rank = 1
    """)

    fct.write \
       .format("delta") \
       .mode("overwrite") \
       .save(os.path.join(GOLD, "fct_price_position"))

    print(f"[gold] fct_price_position written: {fct.count()} rows")

    print("\n--- Price Position Sample ---")
    fct.select(
        "product_name", "unit_cost",
        "competitor_avg_price", "price_index", "cheapest_competitor"
    ).orderBy("price_index").show(10, truncate=False)


if __name__ == "__main__":
    spark = get_spark()
    build_dim_product(spark)
    build_fct_price_position(spark)
    spark.stop()
