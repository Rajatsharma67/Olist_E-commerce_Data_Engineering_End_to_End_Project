import os

# Hadoop configuration for Windows
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"

# Add Hadoop bin directory to PATH
os.environ["PATH"] = (
    os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]
)

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import duckdb

# initialize the SparkSession

spark = (
    SparkSession.builder
    .appName("olist-gold-data-transformation")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("SparkSession initialized successfully, PySpark version:", spark.version)

connection = duckdb.connect(
    r"C:\Users\Rajat\Downloads\Olist_E-commerce_Data_Engineering\data\warehouse\olist.duckdb"
)

# Verify the connection

print("DuckDB connection established successfully.", "DuckDB version:", duckdb.__version__)
print(connection.execute("PRAGMA database_list").fetchall())

print(connection.execute("SHOW SCHEMAS").fetchall())

# Reading the transformed data from silver layer

orders_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_FT_MART.FACT_ORDERS").fetchdf()

orders_silver_df = spark.createDataFrame(orders_silver_df)

order_items_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_FT_MART.FACT_ORDER_ITEMS").fetchdf()

order_items_silver_df = spark.createDataFrame(order_items_silver_df)

order_payments_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_FT_MART.FACT_PAYMENTS").fetchdf()

order_payments_silver_df = spark.createDataFrame(order_payments_silver_df)

order_review_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_FT_MART.FACT_ORDER_REVIEWS").fetchdf()

order_review_silver_df = spark.createDataFrame(order_review_silver_df)

customer_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_DM_MART.DIM_CUSTOMERS").fetchdf()

customer_silver_df = spark.createDataFrame(customer_silver_df)

product_category_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_DM_MART.DIM_PRODUCT_CATEGORY").fetchdf()

product_category_silver_df = spark.createDataFrame(product_category_silver_df)

product_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_DM_MART.DIM_PRODUCTS").fetchdf()

product_silver_df = spark.createDataFrame(product_silver_df)

selller_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_DM_MART.DIM_SELLERS").fetchdf()

selller_silver_df = spark.createDataFrame(selller_silver_df)

location_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_GEO_MART.DIM_GEOLOCATION").fetchdf()

location_silver_df = spark.createDataFrame(location_silver_df)

calender_silver_df = connection.execute("SELECT * FROM OLIST.OLIST_PERIOD_MART.DIM_DATE").fetchdf()

calender_silver_df = spark.createDataFrame(calender_silver_df)



# Creating Temporary Views

orders_silver_df.createOrReplaceTempView("orders")
order_items_silver_df.createOrReplaceTempView("order_items")
order_payments_silver_df.createOrReplaceTempView("payments")
order_review_silver_df.createOrReplaceTempView("reviews")
customer_silver_df.createOrReplaceTempView("customer")
product_category_silver_df.createOrReplaceTempView("product_category")
product_silver_df.createOrReplaceTempView("product")
selller_silver_df.createOrReplaceTempView("seller")
location_silver_df.createOrReplaceTempView("geo_location")
calender_silver_df.createOrReplaceTempView("calender")

# Creation of OBT Temp View

obt_temp_view_df = spark.sql(
    """
    WITH customer_cte as 
(
SELECT customer_id as customer_id,
customer_zip_code_prefix as customer_city_zip_code,
geo_loc.geolocation_city as customer_city,
geo_loc.geolocation_state as customer_state
FROM 
customer as cust_cte
INNER JOIN geo_location as geo_loc ON cust_cte.customer_zip_code_prefix = geo_loc.geolocation_zip_code_prefix
),

jn_orders_cte as (
SELECT
cust.customer_id,
cust.customer_city_zip_code,
cust.customer_city,
cust.customer_state,
ordr.order_id as order_id,
ordr.order_status as order_status,
ordr.order_purchase_timestamp as order_purchased_time,
ordr.order_approved_at as order_accepted,
ordr.order_delivered_carrier_date as order_delivered_to_shipping_company,
ordr.order_delivered_customer_date as order_delivered_to_customer,
ordr.order_estimated_delivery_date as estimated_delivery_date
FROM orders as ordr
INNER JOIN customer_cte as cust ON ordr.customer_id = cust.customer_id
),

jn_order_items_cte as (
SELECT
ordr_cte.customer_id,
ordr_cte.customer_city_zip_code,
ordr_cte.customer_city,
ordr_cte.customer_state,
ordr_cte.order_id,
ordr_cte.order_status,
ordr_cte.order_purchased_time,
ordr_cte.order_accepted,
ordr_cte.order_delivered_to_shipping_company,
ordr_cte.order_delivered_to_customer,
ordr_cte.estimated_delivery_date,
item.order_item_id,
item.product_id,
item.seller_id,
item.shipping_limit_date as seller_shipping_deadline, 
item.price,
item.freight_value
FROM order_items as item
INNER JOIN jn_orders_cte as ordr_cte ON item.order_id = ordr_cte.order_id
),

jn_products as (
SELECT
items_cte.customer_id,
items_cte.customer_city_zip_code,
items_cte.customer_city,
items_cte.customer_state,
items_cte.order_id,
items_cte.order_status,
items_cte.order_purchased_time,
items_cte.order_accepted,
items_cte.order_delivered_to_shipping_company,
items_cte.order_delivered_to_customer,
items_cte.estimated_delivery_date,
items_cte.order_item_id,
items_cte.product_id,
items_cte.seller_id,
items_cte.seller_shipping_deadline, 
items_cte.price,
items_cte.freight_value,
prdct.product_category_name as product_category_name_brazilian
FROM product as prdct
INNER JOIN jn_order_items_cte as items_cte ON prdct.product_id = items_cte.product_id
),

jn_product_category_translation as (
SELECT
products.customer_id,
products.customer_city_zip_code,
products.customer_city,
products.customer_state,
products.order_id,
products.order_status,
products.order_purchased_time,
products.order_accepted,
products.order_delivered_to_shipping_company,
products.order_delivered_to_customer,
products.estimated_delivery_date,
products.order_item_id,
products.product_id,
products.seller_id,
products.seller_shipping_deadline, 
products.price,
products.freight_value,
products.product_category_name_brazilian,
category.product_category_name_english
FROM product_category as category
LEFT JOIN jn_products as products ON trim(category.product_category_name) = trim(products.product_category_name_brazilian)
),

jn_seller_cte as (
SELECT
category_trans.customer_id,
category_trans.customer_city_zip_code,
category_trans.customer_city,
category_trans.customer_state,
category_trans.order_id,
category_trans.order_status,
category_trans.order_purchased_time,
category_trans.order_accepted,
category_trans.order_delivered_to_shipping_company,
category_trans.order_delivered_to_customer,
category_trans.estimated_delivery_date,
category_trans.order_item_id,
category_trans.product_id,
category_trans.seller_id,
category_trans.seller_shipping_deadline, 
category_trans.price,
category_trans.freight_value,
category_trans.product_category_name_brazilian,
category_trans.product_category_name_english,
seller.seller_zip_code_prefix as seller_zip_code,
seller.seller_city,
seller.seller_state
FROM seller as seller
INNER JOIN jn_product_category_translation as category_trans ON seller.seller_id = category_trans.seller_id
),

jn_payments_cte as (
SELECT 
seller_cte.customer_id,
seller_cte.customer_city_zip_code,
seller_cte.customer_city,
seller_cte.customer_state,
seller_cte.order_id,
seller_cte.order_status,
seller_cte.order_purchased_time,
seller_cte.order_accepted,
seller_cte.order_delivered_to_shipping_company,
seller_cte.order_delivered_to_customer,
seller_cte.estimated_delivery_date,
seller_cte.order_item_id,
seller_cte.product_id,
seller_cte.seller_id,
seller_cte.seller_shipping_deadline, 
seller_cte.price,
seller_cte.freight_value,
seller_cte.product_category_name_brazilian,
seller_cte.product_category_name_english,
seller_cte.seller_zip_code,
geo_loc.geolocation_city as seller_city,
geo_loc.geolocation_state as seller_state,
payments.payment_type,
payments.payment_installments,
payments.payment_value
FROM payments as payments
INNER JOIN jn_seller_cte as seller_cte ON payments.order_id = seller_cte.order_id
INNER JOIN geo_location as geo_loc ON seller_cte.seller_zip_code = geo_loc.geolocation_zip_code_prefix
),

jn_order_reviews as (
SELECT
payment_cte.customer_id,
payment_cte.customer_city_zip_code,
payment_cte.customer_city,
payment_cte.customer_state,
payment_cte.order_id,
payment_cte.order_status,
payment_cte.order_purchased_time,
payment_cte.order_accepted,
payment_cte.order_delivered_to_shipping_company,
payment_cte.order_delivered_to_customer,
payment_cte.estimated_delivery_date,
payment_cte.order_item_id,
payment_cte.product_id,
payment_cte.seller_id,
payment_cte.seller_shipping_deadline, 
payment_cte.price,
payment_cte.freight_value,
payment_cte.product_category_name_brazilian,
payment_cte.product_category_name_english,
payment_cte.seller_zip_code,
payment_cte.seller_city,
payment_cte.seller_state,
payment_cte.payment_type,
payment_cte.payment_installments,
payment_cte.payment_value,
ordr_review.review_score
FROM reviews as ordr_review
INNER JOIN jn_payments_cte as payment_cte ON ordr_review.order_id = payment_cte.order_id
),

jn_order_accepted_day as (
SELECT
ordr_rv.customer_id,
ordr_rv.customer_city_zip_code,
ordr_rv.customer_city,
ordr_rv.customer_state,
ordr_rv.order_id,
ordr_rv.order_status,
ordr_rv.order_purchased_time,
ordr_rv.order_accepted,
ordr_rv.order_delivered_to_shipping_company,
ordr_rv.order_delivered_to_customer,
ordr_rv.estimated_delivery_date,
ordr_rv.order_item_id,
ordr_rv.product_id,
ordr_rv.seller_id,
ordr_rv.seller_shipping_deadline, 
ordr_rv.price,
ordr_rv.freight_value,
ordr_rv.product_category_name_brazilian,
ordr_rv.product_category_name_english,
ordr_rv.seller_zip_code,
ordr_rv.seller_city,
ordr_rv.seller_state,
ordr_rv.payment_type,
ordr_rv.payment_installments,
ordr_rv.payment_value,
ordr_rv.review_score, 
dm_date.day as order_accepted_day,
dm_date.day_name as order_accepted_day_name,
dm_date.month_name as order_accepted_month,
cast(dm_date.year as varchar(4)) as order_accepted_year
FROM calender as dm_date
INNER JOIN jn_order_reviews as ordr_rv ON date(dm_date.FULL_DATE) = date(ordr_rv.order_accepted)
),

jn_order_shipping_day as (
SELECT
ordr_acc.customer_id,
ordr_acc.customer_city_zip_code,
ordr_acc.customer_city,
ordr_acc.customer_state,
ordr_acc.order_id,
ordr_acc.order_status,
ordr_acc.order_purchased_time,
ordr_acc.order_accepted,
ordr_acc.order_delivered_to_shipping_company,
ordr_acc.order_delivered_to_customer,
ordr_acc.estimated_delivery_date,
ordr_acc.order_item_id,
ordr_acc.product_id,
ordr_acc.seller_id,
ordr_acc.seller_shipping_deadline, 
ordr_acc.price,
ordr_acc.freight_value,
ordr_acc.product_category_name_brazilian,
ordr_acc.product_category_name_english,
ordr_acc.seller_zip_code,
ordr_acc.seller_city,
ordr_acc.seller_state,
ordr_acc.payment_type,
ordr_acc.payment_installments,
ordr_acc.payment_value,
ordr_acc.review_score, 
ordr_acc.order_accepted_day,
ordr_acc.order_accepted_day_name,
ordr_acc.order_accepted_month,
ordr_acc.order_accepted_year,
dm_date.day as order_shipped_day,
dm_date.day_name as order_shipped_day_name,
dm_date.month_name as order_shipped_month,
cast(dm_date.year as varchar(4)) as order_shipped_year
FROM calender as dm_date
INNER JOIN jn_order_accepted_day as ordr_acc ON date(dm_date.FULL_DATE) = date(ordr_acc.order_delivered_to_shipping_company)
),

jn_order_customer_delivered_day as (
SELECT
ordr_ship.customer_id,
ordr_ship.customer_city_zip_code,
ordr_ship.customer_city,
ordr_ship.customer_state,
ordr_ship.order_id,
ordr_ship.order_status,
ordr_ship.order_purchased_time,
ordr_ship.order_accepted,
ordr_ship.order_delivered_to_shipping_company,
ordr_ship.order_delivered_to_customer,
ordr_ship.estimated_delivery_date,
ordr_ship.order_item_id,
ordr_ship.product_id,
ordr_ship.seller_id,
ordr_ship.seller_shipping_deadline, 
ordr_ship.price,
ordr_ship.freight_value,
ordr_ship.product_category_name_brazilian,
ordr_ship.product_category_name_english,
ordr_ship.seller_zip_code,
ordr_ship.seller_city,
ordr_ship.seller_state,
ordr_ship.payment_type,
ordr_ship.payment_installments,
ordr_ship.payment_value,
ordr_ship.review_score, 
ordr_ship.order_accepted_day,
ordr_ship.order_accepted_day_name,
ordr_ship.order_accepted_month,
ordr_ship.order_accepted_year,
ordr_ship.order_shipped_day,
ordr_ship.order_shipped_day_name,
ordr_ship.order_shipped_month,
ordr_ship.order_shipped_year,
dm_date.day as order_delivered_to_customer_day,
dm_date.day_name as order_delivered_to_customer_day_name,
dm_date.month_name as order_delivered_to_customer_month,
cast(dm_date.year as varchar(4)) as order_delivered_to_customer_year
FROM calender as dm_date
INNER JOIN jn_order_shipping_day as ordr_ship ON date(dm_date.FULL_DATE) = date(ordr_ship.order_delivered_to_customer)
),

jn_order_estimated_day as (
SELECT
ordr_cust.customer_id,
ordr_cust.customer_city_zip_code,
ordr_cust.customer_city,
ordr_cust.customer_state,
ordr_cust.order_id,
ordr_cust.order_status,
ordr_cust.order_purchased_time,
ordr_cust.order_accepted,
ordr_cust.order_delivered_to_shipping_company,
ordr_cust.order_delivered_to_customer,
ordr_cust.estimated_delivery_date,
ordr_cust.order_item_id,
ordr_cust.product_id,
ordr_cust.seller_id,
ordr_cust.seller_shipping_deadline, 
ordr_cust.price,
ordr_cust.freight_value,
ordr_cust.product_category_name_brazilian,
ordr_cust.product_category_name_english,
ordr_cust.seller_zip_code,
ordr_cust.seller_city,
ordr_cust.seller_state,
ordr_cust.payment_type,
ordr_cust.payment_installments,
ordr_cust.payment_value,
ordr_cust.review_score, 
ordr_cust.order_accepted_day,
ordr_cust.order_accepted_day_name,
ordr_cust.order_accepted_month,
ordr_cust.order_accepted_year,
ordr_cust.order_shipped_day,
ordr_cust.order_shipped_day_name,
ordr_cust.order_shipped_month,
ordr_cust.order_shipped_year,
ordr_cust.order_delivered_to_customer_day,
ordr_cust.order_delivered_to_customer_day_name,
ordr_cust.order_delivered_to_customer_month,
ordr_cust.order_delivered_to_customer_year,
dm_date.day as order_estimated_delivery_day,
dm_date.day_name as order_estimated_delivery_day_name,
dm_date.month_name as order_estimated_delivery_month,
cast(dm_date.year as varchar(4)) as order_estimated_delivery_year
FROM calender as dm_date
INNER JOIN jn_order_customer_delivered_day as ordr_cust ON date(dm_date.FULL_DATE) = date(ordr_cust.estimated_delivery_date)
),

jn_order_purchase_day as (
SELECT
ordr_estd.customer_id,
ordr_estd.customer_city_zip_code,
ordr_estd.customer_city,
ordr_estd.customer_state,
ordr_estd.order_id,
ordr_estd.order_status,
ordr_estd.order_purchased_time,
ordr_estd.order_accepted,
ordr_estd.order_delivered_to_shipping_company,
ordr_estd.order_delivered_to_customer,
ordr_estd.estimated_delivery_date,
ordr_estd.order_item_id,
ordr_estd.product_id,
ordr_estd.seller_id,
ordr_estd.seller_shipping_deadline, 
ordr_estd.price,
ordr_estd.freight_value,
ordr_estd.product_category_name_brazilian,
ordr_estd.product_category_name_english,
ordr_estd.seller_zip_code,
ordr_estd.seller_city,
ordr_estd.seller_state,
ordr_estd.payment_type,
ordr_estd.payment_installments,
ordr_estd.payment_value,
ordr_estd.review_score, 
dm_date.day as order_purchase_day,
dm_date.day_name as order_purchase_day_name,
dm_date.month_name as order_purchase_month,
cast(dm_date.year as varchar(4)) as order_purchase_year,
ordr_estd.order_accepted_day,
ordr_estd.order_accepted_day_name,
ordr_estd.order_accepted_month,
ordr_estd.order_accepted_year,
ordr_estd.order_shipped_day,
ordr_estd.order_shipped_day_name,
ordr_estd.order_shipped_month,
ordr_estd.order_shipped_year,
ordr_estd.order_delivered_to_customer_day,
ordr_estd.order_delivered_to_customer_day_name,
ordr_estd.order_delivered_to_customer_month,
ordr_estd.order_delivered_to_customer_year,
ordr_estd.order_estimated_delivery_day,
ordr_estd.order_estimated_delivery_day_name,
ordr_estd.order_estimated_delivery_month,
ordr_estd.order_estimated_delivery_year
FROM calender as dm_date
INNER JOIN jn_order_estimated_day as ordr_estd ON date(dm_date.FULL_DATE) = date(ordr_estd.order_purchased_time)
) 

SELECT
    -- 1. Customer Information
    customer_id,
    customer_city_zip_code,
    customer_city,
    customer_state,

    -- 2. Order Information
    order_id,
    order_status,
    order_purchased_time,
    order_accepted,
    order_delivered_to_shipping_company,
    order_delivered_to_customer,
    estimated_delivery_date,

    -- 3. Order Item & Product Information
    order_item_id,
    product_id,
    seller_id,
    seller_shipping_deadline,
    price,
    freight_value,
    product_category_name_brazilian,
    product_category_name_english,

    -- 4. Seller Information
    seller_zip_code,
    seller_city,
    seller_state,

    -- 5. Payment Information
    payment_type,
    payment_installments,
    payment_value,

    -- 6. Review Information
    review_score,

    -- 7. Order Purchase Date Attributes
    order_purchase_day,
    order_purchase_day_name,
    order_purchase_month,
    order_purchase_year,

    -- 8. Order Accepted Date Attributes
    order_accepted_day,
    order_accepted_day_name,
    order_accepted_month,
    order_accepted_year,

    -- 9. Order Shipped Date Attributes
    order_shipped_day,
    order_shipped_day_name,
    order_shipped_month,
    order_shipped_year,

    -- 10. Customer Delivery Date Attributes
    order_delivered_to_customer_day,
    order_delivered_to_customer_day_name,
    order_delivered_to_customer_month,
    order_delivered_to_customer_year,

    -- 11. Estimated Delivery Date Attributes
    order_estimated_delivery_day,
    order_estimated_delivery_day_name,
    order_estimated_delivery_month,
    order_estimated_delivery_year

    FROM jn_order_purchase_day;
    """
)

obt_temp_view_df.createOrReplaceTempView("obt_order")

print("Gold OBT DataFrame schema:")
obt_temp_view_df.printSchema()

print("Gold OBT row count:", obt_temp_view_df.count())

obt_temp_view_df.write.mode("overwrite").parquet("./data/processed/gold/obt_orders/")

# Loading into OLIST.OLIST_GOLD_MART.OBT_ORDERS

connection.execute("TRUNCATE TABLE OLIST.OLIST_GOLD_MART.OBT_ORDERS")
connection.execute("INSERT INTO OLIST.OLIST_GOLD_MART.OBT_ORDERS SELECT * FROM parquet_scan('./data/processed/gold/obt_orders/*.parquet')")

connection.commit()

connection.close()

print("OBT_ORDERS loaded successfully")