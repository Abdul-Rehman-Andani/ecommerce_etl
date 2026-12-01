from pyspark.sql import functions as F
from pyspark import pipelines as dp

BASE_PATH = "s3://ecommerce-etl-pipeline-bucket/public"
PRODUCTS_PATH = f"{BASE_PATH}/products"

@dp.table(
    name="ecommerce_etl_pipeline.bronze.products_v2",
    comment="Reading raw data of products from AWS",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "parquet",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)
def products_bronze(): 
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", 100)
        .load(PRODUCTS_PATH)
    )

    return df.withColumn("bronze_ingestion_time", F.current_timestamp())