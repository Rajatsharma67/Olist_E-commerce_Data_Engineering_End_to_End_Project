from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import duckdb

connection = duckdb.connect(
    r"C:\Users\Rajat\Downloads\Olist_E-commerce_Data_Engineering\data\warehouse\olist.duckdb"
)

# Verify the connection

print("DuckDB connection established successfully.", "DuckDB version:", duckdb.__version__)
print(connection.execute("PRAGMA database_list").fetchall())

print(connection.execute("SHOW SCHEMAS").fetchall())

# Loading the Parquet files into DuckDB tables 

# Loading the dimensional tables into schema OLIST_DM_MART

connection.execute("TRUNCATE TABLE OLIST.OLIST_DM_MART.DIM_CUSTOMERS")
connection.execute("INSERT INTO OLIST.OLIST_DM_MART.DIM_CUSTOMERS SELECT * FROM parquet_scan('./data/processed/silver/customers/*.parquet')")

connection.execute("TRUNCATE TABLE OLIST.OLIST_DM_MART.DIM_PRODUCT_CATEGORY")
connection.execute("INSERT INTO OLIST.OLIST_DM_MART.DIM_PRODUCT_CATEGORY SELECT * FROM parquet_scan('./data/processed/silver/product_category/*.parquet')")

connection.execute("TRUNCATE TABLE OLIST.OLIST_DM_MART.DIM_PRODUCTS")
connection.execute("INSERT INTO OLIST.OLIST_DM_MART.DIM_PRODUCTS SELECT * FROM parquet_scan('./data/processed/silver/products/*.parquet')")

connection.execute("TRUNCATE TABLE OLIST.OLIST_DM_MART.DIM_SELLERS")
connection.execute("INSERT INTO OLIST.OLIST_DM_MART.DIM_SELLERS SELECT * FROM parquet_scan('./data/processed/silver/sellers/*.parquet')")

# Loading the fact tables into schema OLIST_FT_MART

connection.execute("TRUNCATE TABLE OLIST.OLIST_FT_MART.FACT_ORDERS")
connection.execute("INSERT INTO OLIST.OLIST_FT_MART.FACT_ORDERS SELECT * FROM parquet_scan('./data/processed/silver/orders/*.parquet')")

connection.execute("TRUNCATE TABLE OLIST.OLIST_FT_MART.FACT_ORDER_ITEMS")
connection.execute("INSERT INTO OLIST.OLIST_FT_MART.FACT_ORDER_ITEMS SELECT * FROM parquet_scan('./data/processed/silver/order_items/*.parquet')")

connection.execute("TRUNCATE TABLE OLIST.OLIST_FT_MART.FACT_PAYMENTS")
connection.execute("INSERT INTO OLIST.OLIST_FT_MART.FACT_PAYMENTS SELECT * FROM parquet_scan('./data/processed/silver/order_payments/*.parquet')")


connection.execute("TRUNCATE TABLE OLIST.OLIST_FT_MART.FACT_ORDER_REVIEWS")

connection.execute("""INSERT INTO OLIST.OLIST_FT_MART.FACT_ORDER_REVIEWS (review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp) 
    SELECT review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp FROM parquet_scan('./data/processed/silver/order_reviews/*.parquet')""")

# Loading the dimensional tables into schema OLIST_GEO_MART

connection.execute("TRUNCATE TABLE OLIST.OLIST_GEO_MART.DIM_GEOLOCATION")
connection.execute("INSERT INTO OLIST.OLIST_GEO_MART.DIM_GEOLOCATION SELECT * FROM parquet_scan('./data/processed/silver/geolocation/*.parquet')")

# Loading the calender data into calender table into schema OLIST_PERIOD_MART

connection.execute("""INSERT INTO OLIST.OLIST_PERIOD_MART.DIM_DATE
WITH calendar AS (
    SELECT CAST(d AS DATE) AS FULL_DATE
    FROM generate_series(
        DATE '2016-01-01',
        DATE '2020-12-31',
        INTERVAL 1 DAY
    ) AS t(d)
)

SELECT
    CAST(STRFTIME(FULL_DATE, '%Y%m%d') AS INTEGER) AS DATE_KEY,
    FULL_DATE,
    DAY(FULL_DATE) AS DAY,
    STRFTIME(FULL_DATE, '%A') AS DAY_NAME,
    ISODOW(FULL_DATE) AS DAY_OF_WEEK,
    WEEK(FULL_DATE) AS WEEK_OF_YEAR,
    MONTH(FULL_DATE) AS MONTH,
    STRFTIME(FULL_DATE, '%B') AS MONTH_NAME,
    QUARTER(FULL_DATE) AS QUARTER,
    YEAR(FULL_DATE) AS YEAR,

    ISODOW(FULL_DATE) IN (6, 7) AS IS_WEEKEND,

    DAY(FULL_DATE) = 1 AS IS_MONTH_START,

    FULL_DATE = LAST_DAY(FULL_DATE) AS IS_MONTH_END,

    FULL_DATE = DATE_TRUNC('quarter', FULL_DATE)::DATE
        AS IS_QUARTER_START,

    FULL_DATE = LAST_DAY(
        DATE_TRUNC('quarter', FULL_DATE) + INTERVAL '2 months'
    ) AS IS_QUARTER_END,

    STRFTIME(FULL_DATE, '%m-%d') = '01-01'
        AS IS_YEAR_START,

    STRFTIME(FULL_DATE, '%m-%d') = '12-31'
        AS IS_YEAR_END

FROM calendar

ON CONFLICT (DATE_KEY) DO NOTHING;""")

connection.commit()

connection.close()