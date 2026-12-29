from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# initialize the SparkSession

spark = (
    SparkSession.builder
    .appName("olist-order-data-transformation")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("SparkSession initialized successfully, PySpark version:", spark.version)

# Reading Orders, order items, payments, reviews

orders_df = spark.read.parquet("./data/processed/bronze/orders/")
order_items_df = spark.read.parquet("./data/processed/bronze/order_items/")
order_payments_df = spark.read.parquet("./data/processed/bronze/order_payments/")
order_reviews_df = spark.read.parquet("./data/processed/bronze/reviews/")

# validating the dataframes

orders_df.show(5, truncate=False)
order_items_df.show(5, truncate=False)
order_payments_df.show(5, truncate=False)
order_reviews_df.show(5, truncate=False)

# Handling nulls

orders_df = orders_df.fillna({"order_approved_at": "1999-01-01 00:00:00", "order_delivered_carrier_date": "1999-01-01 00:00:00", "order_delivered_customer_date": "1999-01-01 00:00:00", "order_estimated_delivery_date": "1999-01-01 00:00:00"})
order_items_df = order_items_df.fillna({"shipping_limit_date": "1999-01-01 00:00:00"})
order_payments_df = order_payments_df.fillna({"payment_value": 0.0})
order_reviews_df = order_reviews_df.fillna({"review_score": 0})

# Datatype conversion

orders_df = orders_df.withColumn("order_id", col("order_id").cast("string")).withColumn("customer_id", col("customer_id").cast("string")).withColumn("order_status", col("order_status").cast("string")).withColumn("order_purchase_timestamp", to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")).withColumn("order_approved_at", to_timestamp(col("order_approved_at"), "yyyy-MM-dd HH:mm:ss")).withColumn("order_delivered_carrier_date", to_timestamp(col("order_delivered_carrier_date"), "yyyy-MM-dd HH:mm:ss")).withColumn("order_delivered_customer_date", to_timestamp(col("order_delivered_customer_date"), "yyyy-MM-dd HH:mm:ss")).withColumn("order_estimated_delivery_date", to_timestamp(col("order_estimated_delivery_date"), "yyyy-MM-dd HH:mm:ss"))

orders_df.printSchema()

order_items_df = order_items_df.select(col("order_id").cast("string"), col("order_item_id").cast("int"), col("product_id").cast("string"), col("seller_id").cast("string"), col("shipping_limit_date").cast("timestamp"), col("price").cast("decimal(10,2)"), col("freight_value").cast("decimal(10,2)"))

order_items_df.printSchema()

order_payments_df = order_payments_df.select(col("order_id").cast("string"), col("payment_sequential").cast("int"), col("payment_type").cast("string"), col("payment_installments").cast("int"), col("payment_value").cast("decimal(10,2)"))

order_payments_df.printSchema()

order_reviews_df = order_reviews_df \
     .withColumn(
        "review_score",
        expr("try_cast(review_score AS INT)")
    ) \
    .withColumn(
        "review_creation_date",
        try_to_timestamp(
            col("review_creation_date"),
            lit("yyyy-MM-dd HH:mm:ss")
        )
    ) \
    .withColumn(
        "review_answer_timestamp",
        try_to_timestamp(
            col("review_answer_timestamp"),
            lit("yyyy-MM-dd HH:mm:ss")
        )
    ) \
    .filter(
        col("review_score").isNotNull() &
        col("review_creation_date").isNotNull() &
        col("review_answer_timestamp").isNotNull()
    )

order_reviews_df.show(5 , truncate=False)

order_reviews_df = order_reviews_df.select(col("review_id").cast("string"), col("order_id").cast("string"), col("review_score").cast("int"), col("review_comment_title").cast("string"), col("review_comment_message").cast("string"), to_timestamp(col("review_creation_date"), "yyyy-MM-dd HH:mm:ss").alias("review_creation_date"), to_timestamp(col("review_answer_timestamp"), "yyyy-MM-dd HH:mm:ss").alias("review_answer_timestamp"))

order_reviews_df.printSchema()

# Removing duplicates from the DataFrames

orders_df = orders_df.dropDuplicates(["order_id"])
order_items_df = order_items_df.dropDuplicates(["order_id", "product_id"])
order_payments_df = order_payments_df.dropDuplicates(["order_id", "payment_sequential"])
order_reviews_df = order_reviews_df.dropDuplicates(["review_id"])

# Loading the transformed DataFrames into Parquet files

orders_df.write.mode("overwrite").parquet("./data/processed/silver/orders/")
order_items_df.write.mode("overwrite").parquet("./data/processed/silver/order_items/")
order_payments_df.write.mode("overwrite").parquet("./data/processed/silver/order_payments/")
order_reviews_df.write.mode("overwrite").parquet("./data/processed/silver/order_reviews/")

# Stop Spark

spark.stop()