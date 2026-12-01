from pyspark.sql import functions as F
from pyspark import pipelines as dp

# ==========================================
# 1. SILVER LAYER (Staging & Cleansing View)
# ==========================================
@dp.view(
    name="products_silver_staging",
    comment="Cleaned and validated products data ready for CDC upsert"
)
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dp.expect("valid_price", "price >= 0")
def products_silver_staging():
    df_bronze = spark.readStream.table("ecommerce_etl_pipeline.bronze.products_v2")

    return (
        df_bronze.dropDuplicates()
            .withColumn("product_id", F.col("product_id").cast("long"))
            .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
            .withColumn("category", F.initcap(F.trim(F.col("category"))))
            .withColumn("price", F.col("price").cast("double"))
            .withColumn("stock_quantity", F.col("stock_quantity").cast("long"))
            .withColumn(
                "created_at",
                F.coalesce(F.col("created_at").cast("timestamp"), F.current_timestamp())
            )
            .withColumn(
                "updated_at",
                F.coalesce(F.col("updated_at").cast("timestamp"), F.current_timestamp())
            )
            .withColumn("op", F.col("Op"))
    )

# ==========================================
# 2. SILVER LAYER (Target SCD Type 1 Table)
# ==========================================
dp.create_streaming_table(
    name="ecommerce_etl_pipeline.silver.products_v2",
    comment="Products silver table populated via CDC upserts",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

dp.create_auto_cdc_flow(
    target="ecommerce_etl_pipeline.silver.products_v2",
    source="products_silver_staging",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
    apply_as_deletes=F.expr("op = 'D'"),
    except_column_list=["op"],
)