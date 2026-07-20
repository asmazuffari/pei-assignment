# Databricks notebook source
# DBTITLE 1,install pytest
# MAGIC %pip install pytest

# COMMAND ----------

# DBTITLE 1,import libraries
import pytest
from pyspark.sql import SparkSession

# COMMAND ----------

# DBTITLE 1,import ingestion code notebook
# MAGIC %run /Workspace/Users/asma21193@gmail.com/pei_assessment/codebase/ingestion

# COMMAND ----------

# MAGIC %md
# MAGIC # Pytests Functions

# COMMAND ----------

# DBTITLE 1,Fixture
@pytest.fixture
def spark():
    return SparkSession.builder.getOrCreate()

# COMMAND ----------

# DBTITLE 1,Customer Table Creation
def test_customer_table_created(spark):
    spark.sql("DROP TABLE IF EXISTS default.customer")
    ingest_customer_data()
    assert spark.catalog.tableExists("default.customer")
    assert spark.table("default.customer").count() > 0

# COMMAND ----------

# DBTITLE 1,Order Table Creation
def test_order_table_created(spark):
    spark.sql("DROP TABLE IF EXISTS default.order")
    ingest_order_data()
    assert spark.catalog.tableExists("default.order")
    assert spark.table("default.order").count() > 0

# COMMAND ----------

# DBTITLE 1,Product Table Creation
def test_product_table_created(spark):
    spark.sql("DROP TABLE IF EXISTS default.product")
    ingest_product_data()
    assert spark.catalog.tableExists("default.product")
    assert spark.table("default.product").count() > 0

# COMMAND ----------

# DBTITLE 1,Test Schema
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

def test_customer_schema(spark):
    
    spark.sql("DROP TABLE IF EXISTS default.order")
    ingest_customer_data(spark)

    df = spark.table("default.customer")

    expected_schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("region", StringType(), True)
    ])

    assert df.schema == expected_schema

# COMMAND ----------

# DBTITLE 1,Test Data Load Date
from pyspark.sql.functions import current_timestamp, expr

def test_data_load_date_recent(spark):
    
    spark.sql("DROP TABLE IF EXISTS default.order")
    ingest_customer_data(spark)

    df = spark.table("default.customer")

    recent_count = df.filter(
        col("data_load_date") >= expr("current_timestamp() - INTERVAL 10 MINUTES")
    ).count()

    assert recent_count == df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC # Execution - PyTests

# COMMAND ----------

# DBTITLE 1,Execute
test_customer_table_created(spark)
test_order_table_created(spark)
test_product_table_created(spark)
test_customer_schema(spark)
test_data_load_date_recent(spark)
