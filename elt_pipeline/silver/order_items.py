from pyspark.sql import functions as F
from pyspark import pipelines as dp

# ==========================================
# 1. SILVER LAYER (Staging & Cleansing View)
# ==========================================
@dp.view(
    name="order_items_silver_staging",
    comment="Cleaned and validated order items data ready for CDC upsert"
)
@dp.expect_or_drop("valid_order_item_id", "order_item_id IS NOT NULL")
@dp.expect("valid_quantity", "quantity > 0")
def order_items_silver_staging():
    # Pointing to the new bronze_v2 table
    df_bronze = spark.readStream.table("ecommerce_etl_pipeline.bronze.order_items_v2")

    return (
        df_bronze.dropDuplicates()
            .withColumn("order_item_id", F.col("order_item_id").cast("long"))
            .withColumn("order_id", F.col("order_id").cast("long"))
            .withColumn("product_id", F.col("product_id").cast("long"))
            .withColumn("quantity", F.col("quantity").cast("long"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("subtotal", F.col("subtotal").cast("double"))
            .withColumn("created_at", F.coalesce(F.col("created_at").cast("timestamp"), F.current_timestamp()))
            .withColumn("updated_at", F.coalesce(F.col("updated_at").cast("timestamp"), F.current_timestamp()))
            .withColumn("op", F.col("Op"))
    )

# ==========================================
# 2. SILVER LAYER (Target SCD Type 1 Table)
# ==========================================
dp.create_streaming_table(
    name="ecommerce_etl_pipeline.silver.order_items_v2",
    comment="Order items silver table populated via CDC upserts",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

dp.create_auto_cdc_flow(
    target="ecommerce_etl_pipeline.silver.order_items_v2",
    source="order_items_silver_staging",
    keys=["order_item_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
    apply_as_deletes=F.expr("op = 'D'"), 
    except_column_list=["op"],          
)