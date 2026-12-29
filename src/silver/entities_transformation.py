from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# initialize the SparkSession


spark = (
    SparkSession.builder
    .appName("olist-entities-data-transformation")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("SparkSession initialized successfully, PySpark version:", spark.version)

# Reading customers, geolocation, sellers, products, product category

customers_df = spark.read.parquet("./data/processed/bronze/customers/")
geolocation_df = spark.read.parquet("./data/processed/bronze/geolocation/")
sellers_df = spark.read.parquet("./data/processed/bronze/sellers/")
products_df = spark.read.parquet("./data/processed/bronze/products/")
product_category_df = spark.read.parquet("./data/processed/bronze/product_category/")

# validating the dataframes

customers_df.show(5, truncate=False)
geolocation_df.show(5, truncate=False)
sellers_df.show(5, truncate=False)
products_df.show(5, truncate=False)
product_category_df.show(5, truncate=False)

# Datatype conversion

customers_df = customers_df.select(col("customer_id").cast("string"), col("customer_unique_id").cast("string"), col("customer_zip_code_prefix").cast("string"), col("customer_city").cast("string"), col("customer_state").cast("string"))
geolocation_df = geolocation_df.select(col("geolocation_zip_code_prefix").cast("string"), col("geolocation_lat").cast("decimal(10,6)"), col("geolocation_lng").cast("decimal(10,6)"), col("geolocation_city").cast("string"), col("geolocation_state").cast("string"))
sellers_df = sellers_df.select(col("seller_id").cast("string"), col("seller_zip_code_prefix").cast("string"), col("seller_city").cast("string"), col("seller_state").cast("string"))
products_df = products_df.select(col("product_id").cast("string"), col("product_category_name").cast("string"), col("product_name_lenght").cast("int"), col("product_description_lenght").cast("int"), col("product_photos_qty").cast("int"), col("product_weight_g").cast("int"), col("product_length_cm").cast("decimal(10,2)"), col("product_height_cm").cast("decimal(10,2)"), col("product_width_cm").cast("decimal(10,2)"))
product_category_df = product_category_df.select(col("product_category_name").cast("string"), col("product_category_name_english").cast("string"))

# Removing duplicates from the DataFrames

customers_df = customers_df.dropDuplicates(["customer_id"])
geolocation_df = geolocation_df.dropDuplicates(["geolocation_zip_code_prefix"])
sellers_df = sellers_df.dropDuplicates(["seller_id"])
products_df = products_df.dropDuplicates(["product_id"])
products_category_df = product_category_df.dropDuplicates(["product_category_name"])

# Loading the transformed dataframes into parquet files

customers_df.write.mode("overwrite").parquet("./data/processed/silver/customers/")
geolocation_df.write.mode("overwrite").parquet("./data/processed/silver/geolocation/")
sellers_df.write.mode("overwrite").parquet("./data/processed/silver/sellers/")
products_df.write.mode("overwrite").parquet("./data/processed/silver/products/")
product_category_df.write.mode("overwrite").parquet("./data/processed/silver/product_category/")

# Stop Spark

spark.stop()