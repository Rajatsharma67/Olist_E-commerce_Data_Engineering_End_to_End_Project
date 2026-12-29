from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# initialize the SparkSession

spark = (
    SparkSession.builder
    .appName("olist-data-ingestion")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("SparkSession initialized successfully, PySpark version:", spark.version)

# Read the CSV file into a DataFrame

# Customers DataFrame

customers_df = spark.read.csv("./data/raw/olist_customers_dataset.csv", header=True, inferSchema=True)

customers_df.show(5, truncate=False)

print("Total number of records in customers_df:", customers_df.count())

print("Schema of customers_df:", customers_df.printSchema())

print("Customers DataFrame Information:", customers_df.describe().show())

# Cheking for null values in customers_df for customer_city and customer_state columns

print("Checking for null values in customers_df for customer_city and customer_state columns:" )

customers_df.select(sum(col("customer_city").isNull().cast("int")).alias("count_of_nulls_in_customer_city"), sum(col("customer_state").isNull().cast("int")).alias("count_of_nulls_in_customer_state")).show()

# Loading the customers_df DataFrame into a Parquet file

customers_df.write.mode("overwrite").parquet("./data/processed/bronze/customers/")

# Geo DataFrame

geo_df = spark.read.csv("./data/raw/olist_geolocation_dataset.csv", header=True, inferSchema=True)

geo_df.show(5, truncate=False)

print("Total number of records in geo_df:", geo_df.count())

print("Schema of geo_df:", geo_df.printSchema())

print("Geo DataFrame Information:", geo_df.describe().show())

# Loading the geo_df DataFrame into a Parquet file

geo_df.write.mode("overwrite").parquet("./data/processed/bronze/geolocation/")


# Orders DataFrame

orders_df = spark.read.csv("./data/raw/olist_orders_dataset.csv", header=True, inferSchema=True)

orders_df.show(5, truncate=False)

print("Total number of records in orders_df:", orders_df.count())

print("Schema of orders_df:", orders_df.printSchema())

# Loading the orders_df DataFrame into a Parquet file

orders_df.write.mode("overwrite").parquet("./data/processed/bronze/orders/")

# Order Items DataFrame

order_items_df = spark.read.csv("./data/raw/olist_order_items_dataset.csv", header=True, inferSchema=True)

order_items_df.show(5, truncate=False)

print("Total number of records in order_items_df:", order_items_df.count())

print("Schema of order_items_df:", order_items_df.printSchema())

# Loading the order_items_df DataFrame into a Parquet file

order_items_df.write.mode("overwrite").parquet("./data/processed/bronze/order_items/")

# Order Payments DataFrame

order_payments_df = spark.read.csv("./data/raw/olist_order_payments_dataset.csv", header=True, inferSchema=True)

order_payments_df.show(5, truncate=False)

print("Total number of records in order_payments_df:", order_payments_df.count())

print("Schema of order_payments_df:", order_payments_df.printSchema())

# Loading the order_payments_df DataFrame into a Parquet file

order_payments_df.write.mode("overwrite").parquet("./data/processed/bronze/order_payments/")

# Reviews DataFrame

reviews_df = spark.read.csv("./data/raw/olist_order_reviews_dataset.csv", header=True, inferSchema=True)

reviews_df.show(5, truncate=False)

print("Total number of records in reviews_df:", reviews_df.count())

print("Schema of reviews_df:", reviews_df.printSchema())

# Loading the reviews_df DataFrame into a Parquet file

reviews_df.write.mode("overwrite").parquet("./data/processed/bronze/reviews/")

# Products DataFrame

products_df = spark.read.csv("./data/raw/olist_products_dataset.csv", header=True, inferSchema=True)

products_df.show(5, truncate=False)

print("Total number of records in products_df:", products_df.count())

print("Schema of products_df:", products_df.printSchema())

# Loading the products_df DataFrame into a Parquet file

products_df.write.mode("overwrite").parquet("./data/processed/bronze/products/")

# Sellers DataFrame

sellers_df = spark.read.csv("./data/raw/olist_sellers_dataset.csv", header=True, inferSchema=True)

sellers_df.show(5, truncate=False)

print("Total number of records in sellers_df:", sellers_df.count())

print("Schema of sellers_df:", sellers_df.printSchema())

# Loading the sellers_df DataFrame into a Parquet file

sellers_df.write.mode("overwrite").parquet("./data/processed/bronze/sellers/")

# Product Category DataFrame

product_category_df = spark.read.csv("./data/raw/product_category_name_translation.csv", header=True, inferSchema=True)

product_category_df.show(5, truncate=False)

print("Total number of records in product_category_df:", product_category_df.count())

print("Schema of product_category_df:", product_category_df.printSchema())

# Loading the product_category_df DataFrame into a Parquet file

product_category_df.write.mode("overwrite").parquet("./data/processed/bronze/product_category/")

# Stop the SparkSession

spark.stop()