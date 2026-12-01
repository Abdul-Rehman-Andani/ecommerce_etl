from pyspark.sql import functions as F
from pyspark import pipelines as dp

# ==========================================
# 1. SILVER LAYER (Staging & Cleansing View)
# ==========================================
@dp.view(
    name="orders_silver_staging",
    comment="Cleaned and validated orders data ready for CDC upsert"
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect("valid_amount", "total_amount >= 0")
def orders_silver_staging():
    # Reading directly from your bronze_v2 table
    df_bronze = spark.readStream.table("ecommerce_etl_pipeline.bronze.orders_v2")

    return (
        df_bronze.dropDuplicates()
            .withColumn("order_id", F.col("order_id").cast("long"))
            .withColumn("customer_id", F.col("customer_id").cast("long"))
            .withColumn("order_date", F.col("order_date").cast("timestamp"))
            .withColumn("status", F.upper(F.trim(F.col("status"))))
            .withColumn("total_amount", F.col("total_amount").cast("double"))
            .withColumn("shipping_city", F.initcap(F.trim(F.col("shipping_city"))))
            .withColumn(
                "created_at",
                F.coalesce(F.col("created_at").cast("timestamp"), F.current_timestamp())
            )
            .withColumn(
                "updated_at",
                F.coalesce(F.col("updated_at").cast("timestamp"), F.current_timestamp())
            )
            # Map raw AWS operation column for CDC
            .withColumn("op", F.col("Op"))
    )


# ==========================================
# 2. SILVER LAYER (Target SCD Type 1 Table)
# ==========================================
dp.create_streaming_table(
    name="ecommerce_etl_pipeline.silver.orders_v2",
    comment="Orders silver table populated via CDC upserts",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

dp.create_auto_cdc_flow(
    target="ecommerce_etl_pipeline.silver.orders_v2",
    source="orders_silver_staging",
    keys=["order_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
    apply_as_deletes=F.expr("op = 'D'"),  # Handles capital 'D' deletes from AWS
    except_column_list=["op"],          # Drops the temporary 'op' column from final output
)