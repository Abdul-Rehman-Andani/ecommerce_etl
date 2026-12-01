from pyspark.sql import functions as F
from pyspark import pipelines as dp

# ==========================================
# 1. SILVER LAYER (Staging & Cleansing View)
# ==========================================
@dp.view(
    name="payments_silver_staging",
    comment="Cleaned and validated payments data ready for CDC upsert"
)
@dp.expect_or_drop("valid_payment_id", "payment_id IS NOT NULL")
@dp.expect("valid_amount", "amount >= 0")
def payments_silver_staging():
    df_bronze = spark.readStream.table("ecommerce_etl_pipeline.bronze.payments_v2")

    return (
        df_bronze.dropDuplicates()
            .withColumn("payment_id", F.col("payment_id").cast("long"))
            .withColumn("order_id", F.col("order_id").cast("long"))
            .withColumn("payment_method", F.upper(F.trim(F.col("payment_method"))))
            .withColumn("payment_status", F.upper(F.trim(F.col("payment_status"))))
            .withColumn("amount", F.col("amount").cast("double"))
            .withColumn("payment_date", F.col("payment_date").cast("timestamp"))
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
    name="ecommerce_etl_pipeline.silver.payments_v2",
    comment="Payments silver table populated via CDC upserts",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

dp.create_auto_cdc_flow(
    target="ecommerce_etl_pipeline.silver.payments_v2",
    source="payments_silver_staging",
    keys=["payment_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
    apply_as_deletes=F.expr("op = 'D'"),
    except_column_list=["op"],
)