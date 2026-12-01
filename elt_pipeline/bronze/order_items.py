from pyspark.sql import functions as F
from pyspark import pipelines as dp

BASE_PATH = "s3://ecommerce-etl-pipeline-bucket/public"
ORDER_ITEMS_PATH = f"{BASE_PATH}/order_items/"

@dp.table(
    name="ecommerce_etl_pipeline.bronze.order_items_v2",
    comment="Reading raw data of order items from AWS",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "parquet",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)
def order_items_bronze(): 
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", 100)
        .load(ORDER_ITEMS_PATH)
    )

    return df.withColumn("bronze_ingestion_time", F.current_timestamp())