from pyspark.sql import functions as F
from pyspark import pipelines as dp

@dp.table(
    name="ecommerce_etl_pipeline.gold.fact_sales",
    comment="Gold layer core sales fact table with dimensions joined for dashboards",
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)
def fact_sales():
    df_orders = spark.readStream.table("ecommerce_etl_pipeline.silver.orders")
    df_items = spark.readStream.table("ecommerce_etl_pipeline.silver.order_items")
    df_products = spark.read.table("ecommerce_etl_pipeline.silver.products")
    df_customers = spark.read.table("ecommerce_etl_pipeline.silver.customers")

    return (
        df_items.alias("i")
        .join(df_orders.alias("o"), F.col("i.order_id") == F.col("o.order_id"), "inner")
        .join(df_products.alias("p"), F.col("i.product_id") == F.col("p.product_id"), "inner")
        .join(df_customers.alias("c"), F.col("o.customer_id") == F.col("c.customer_id"), "inner")
        .select(
            F.col("i.order_item_id"),
            F.col("i.order_id"),
            F.col("o.customer_id"),
            F.concat(F.col("c.first_name"), F.lit(" "), F.col("c.last_name")).alias("customer_name"),
            F.col("c.email"),
            F.col("i.product_id"),
            F.col("p.product_name"),
            F.col("p.category"),
            F.col("o.order_date"),
            F.col("o.shipping_city"),
            F.col("i.quantity"),
            F.col("i.unit_price"),
            F.col("i.subtotal"),
            F.col("o.status")
        )
    )