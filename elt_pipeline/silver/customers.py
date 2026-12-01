from pyspark.sql import functions as F
from pyspark import pipelines as dp

# ==========================================
# 1. SILVER LAYER (Staging & Cleansing View)
# ==========================================
@dp.view(
    name="customers_silver_staging",
    comment="Cleaned customer data passing through CDC flags and timestamps"
)
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def customers_silver_staging():
    df_bronze = spark.readStream.table("ecommerce_etl_pipeline.bronze.customers_v2")

    return (
        df_bronze
        .withColumn("customer_id", F.trim(F.col("customer_id")).cast("long"))
        .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
        .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("phone", F.regexp_replace(F.col("phone"), "[^0-9+]", ""))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn("country", F.initcap(F.trim(F.col("country"))))
        .withColumn("created_at", F.coalesce(F.col("created_at").cast("timestamp"), F.current_timestamp()))
        .withColumn("updated_at", F.coalesce(F.col("updated_at").cast("timestamp"), F.current_timestamp()))
        .withColumn("op", F.col("Op")) 
    )


# ==========================================
# 2. SILVER LAYER (Target SCD Type 2 Table)
# ==========================================
dp.create_streaming_table(
    name="ecommerce_etl_pipeline.silver.customers_v2",
    comment="Customer silver master table populated via automated CDC",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

dp.create_auto_cdc_flow(
    target="ecommerce_etl_pipeline.silver.customers_v2",
    source="customers_silver_staging",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
    apply_as_deletes=F.expr("op = 'D'"), 
    except_column_list=["op"],          
)