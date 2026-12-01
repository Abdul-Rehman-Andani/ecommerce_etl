from pyspark.sql import functions as F
from pyspark import pipelines as dp

BASE_PATH = "s3://ecommerce-etl-pipeline-bucket/public"
CUSTOMERS_PATH = f"{BASE_PATH}/customers/"

@dp.table(
    name="ecommerce_etl_pipeline.bronze.customers_v2",
    comment="Reading raw CDC data of customers from AWS append-only",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)
def customers_bronze(): 
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")  # Change to "json" if your AWS files are 
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", 100)
        .load(CUSTOMERS_PATH)
    )

    return df.withColumn("bronze_ingestion_time", F.current_timestamp())