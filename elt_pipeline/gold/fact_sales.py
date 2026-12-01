from pyspark.sql import functions as F
from pyspark import pipelines as dp

@dp.table(
    name="ecommerce_etl_pipeline.gold.fact_sales_v2",
    comment="Gold layer core sales fact table combining items, orders, and products with enriched metrics",
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)
def fact_sales():
    df_orders = spark.readStream.table("ecommerce_etl_pipeline.silver.orders_v2")
    df_items = spark.readStream.table("ecommerce_etl_pipeline.silver.order_items_v2")
    df_products = spark.read.table("ecommerce_etl_pipeline.silver.products_v2")

    return (
        df_items.alias("i")
        .join(df_orders.alias("o"), F.col("i.order_id") == F.col("o.order_id"), "inner")
        .join(df_products.alias("p"), F.col("i.product_id") == F.col("p.product_id"), "inner")
        .select(
            F.col("i.order_item_id"),
            F.col("i.order_id"),
            F.col("o.customer_id"),
            F.col("i.product_id"),
            F.col("p.product_name"),
            F.col("p.category"),
            F.col("o.order_date"),
            F.col("o.shipping_city"),
            F.col("o.status"),
            F.col("i.quantity"),
            F.col("i.unit_price"),
            F.col("i.subtotal"),
            # Added valuable analytical columns
            (F.col("i.quantity") * F.col("i.unit_price")).alias("gross_amount"),
            F.current_timestamp().alias("gold_processed_at")
        )
    )