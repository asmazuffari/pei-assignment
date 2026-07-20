# Databricks notebook source
# DBTITLE 1,Import Libraries
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

# DBTITLE 1,Func: Std columns
def standardize_column_names(df):
    def clean_col(col_name):
        import re
        return re.sub(r'[\s\-]+', '_', col_name.lower())
    new_cols = [clean_col(c) for c in df.columns]
    return df.toDF(*new_cols)

# COMMAND ----------

# MAGIC %md
# MAGIC # Task 1 - Create raw tables for each source dataset

# COMMAND ----------

# DBTITLE 1,Load Customer Data
# Define explicit schema for data quality and type safety
# All fields are StringType to handle data quality issues (e.g., #ERROR! in phone numbers)
def ingest_customer_data():
    schema = StructType([
        StructField("Customer ID", StringType(), True),      # Unique customer identifier (e.g., PW-19240)
        StructField("Customer Name", StringType(), True),    # Full customer name
        StructField("email", StringType(), True),            # Customer email address
        StructField("phone", StringType(), True),            # Phone number (may contain errors)
        StructField("address", StringType(), True),          # Full street address
        StructField("Segment", StringType(), True),          # Customer segment: Consumer, Corporate, Home Office
        StructField("Country", StringType(), True),          # Country name
        StructField("City", StringType(), True),             # City name
        StructField("State", StringType(), True),            # State/Province abbreviation
        StructField("Postal Code", StringType(), True),      # Postal code (string to preserve leading zeros)
        StructField("Region", StringType(), True)            # Geographic region: West, Central, East, South
    ])

    # Load raw Excel file with enforced schema and without header
    df_customer = spark.read.format("excel") \
        .option("header", "false") \
        .schema(schema) \
        .load("/Volumes/workspace/default/pei_assessment/Customer.xlsx")

    # Remove first row (column names)
    first_row = df_customer.limit(1)
    df_customer = df_customer.subtract(first_row)

    df_customer = standardize_column_names(df_customer)

    df_customer = df_customer.withColumn("data_load_date",current_timestamp())

    df_customer.write.format("delta").mode("overwrite").saveAsTable("customer")

# COMMAND ----------

# DBTITLE 1,Load Orders data
# Define explicit schema for orders (all fields as StringType for data quality)
def ingest_order_data():
    schema_orders = StructType([
        StructField("Customer ID", StringType(), True),
        StructField("Discount", StringType(), True),
        StructField("Order Date", StringType(), True),
        StructField("Order ID", StringType(), True),
        StructField("Price", StringType(), True),
        StructField("Product ID", StringType(), True),
        StructField("Profit", StringType(), True),
        StructField("Quantity", StringType(), True),
        StructField("Row ID", StringType(), True),
        StructField("Ship Date", StringType(), True),
        StructField("Ship Mode", StringType(), True)
    ])

    # Load raw multi-line JSON file with enforced schema
    df_orders = spark.read.format("json") \
        .option("multiLine", "true") \
        .schema(schema_orders) \
        .load("/Volumes/workspace/default/pei_assessment/Orders.json")

    df_orders = standardize_column_names(df_orders)

    df_orders = df_orders.withColumn("data_load_date",current_timestamp())

    df_orders.write.format("delta").mode("overwrite").saveAsTable("order")

# COMMAND ----------

# DBTITLE 1,Load Product Data
# Define explicit schema for orders (all fields as StringType for data quality)
def ingest_order_data():
    # Define explicit schema for products (all fields as StringType for data quality)
    schema_products = StructType([
        StructField("Product ID", StringType(), True),      # Unique product identifier
        StructField("Product Name", StringType(), True),    # Product name
        StructField("Category", StringType(), True),        # Product category
        StructField("Sub-Category", StringType(), True),    # Product sub-category
        StructField("Manufacturer", StringType(), True),    # Manufacturer name
        StructField("Price", StringType(), True)            # Product price (string for consistency)
    ])

    # Load raw CSV file without header
    df_products = spark.read.format("csv").option("header", "true").option("schema",schema_products).load("/Volumes/workspace/default/pei_assessment/Products.csv")

    df_products = standardize_column_names(df_products)

    df_products = df_products.withColumn("data_load_date",current_timestamp())

    df_products.write.format("delta").mode("overwrite").saveAsTable("product")