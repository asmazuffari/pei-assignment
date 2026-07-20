# Databricks notebook source
# DBTITLE 1,install pytest
# MAGIC %pip install pytest

# COMMAND ----------

# DBTITLE 1,import libraries
import pytest
from pyspark.sql import SparkSession

# COMMAND ----------

# DBTITLE 1,import transformation notebook
# MAGIC %run /Workspace/Users/asma21193@gmail.com/pei_assessment/codebase/transformations

# COMMAND ----------

# MAGIC %md
# MAGIC # Pytests Functions

# COMMAND ----------

# DBTITLE 1,Fixtures
@pytest.fixture
def spark():
    return SparkSession.builder.getOrCreate()

# COMMAND ----------

# DBTITLE 1,Test Email
def test_email_validation(spark):

    df = spark.createDataFrame([
        ("C001", "abc@test.com"),
        ("C002", "invalid_email")
    ], ["customer_id", "email"])

    df = df.withColumn("phone", F.lit("1234567890")) \
           .withColumn("postal_code", F.lit("560001")) \
           .withColumn("customer_name", F.lit("John"))

    result = enrich_customer_data(df)

    output = {r.customer_id: r.email_valid for r in result.select("customer_id", "email_valid").collect()}

    assert output["C001"] is True
    assert output["C002"] is False

# COMMAND ----------

# DBTITLE 1,Test Customer Id Dupes
def test_duplicate_customer_id(spark):

    df = spark.createDataFrame([
        ("C001", "John"),
        ("C001", "Jane"),
        ("C002", "Bob")
    ], ["customer_id", "customer_name"])

    df = df.withColumn("email", F.lit("a@test.com")) \
           .withColumn("phone", F.lit("1234567890")) \
           .withColumn("postal_code", F.lit("56001"))

    result = enrich_customer_data(df)

    output = {r.customer_id: r.duplicate_customer_id for r in result.select("customer_id", "duplicate_customer_id").distinct().collect()}

    assert output["C001"] is True
    assert output["C002"] is False

# COMMAND ----------

# DBTITLE 1,Test Product ID validation
def test_product_id_validation(spark):

    df = spark.createDataFrame([
        ("OFF-AP-10002892", "Office Supplies", "Paper", "A4 Sheets", 100),
        ("INVALID", "Office Supplies", "Paper", "A4 Sheets", 100)
    ], ["product_id", "category", "sub_category", "product_name", "price_per_product"])

    result = enrich_product_data(df)

    output = {r.product_id: r.product_id_valid
              for r in result.select("product_id", "product_id_valid").collect()}

    assert output["OFF-AP-10002892"] is True
    assert output["INVALID"] is False

# COMMAND ----------

# DBTITLE 1,Test Price validation
def test_price_validation(spark):

    df = spark.createDataFrame([
        ("OFF-AP-10002892", "Office Supplies", "Paper", "A4 Sheets", 100),
        ("FUR-BO-10001798", "Furniture", "Chair", "Chair", -10)
    ], ["product_id", "category", "sub_category", "product_name", "price_per_product"])

    result = enrich_product_data(df)

    output = {r.product_id: r.price_valid
              for r in result.select("product_id", "price_valid").collect()}

    assert output["OFF-AP-10002892"] is True
    assert output["FUR-BO-10001798"] is False

# COMMAND ----------

# DBTITLE 1,Test profit rounding
def test_profit_rounding(spark):

    orders = spark.createDataFrame([
        ("O1","1/1/2024","2/1/2024","Standard","C1","P1","123.456")
    ],[
        "order_id","order_date","ship_date","ship_mode",
        "customer_id","product_id","profit"
    ])

    customer = spark.createDataFrame([
        ("C1",True,True,True,True,False,"John","India")
    ],[
        "customer_id","email_valid","phone_valid",
        "postal_code_valid","customer_name_valid",
        "duplicate_customer_id","customer_name","country"
    ])

    product = spark.createDataFrame([
        ("P1",True,True,True,True,True,False,
         "Laptop","Technology","Accessories")
    ],[
        "product_id","product_id_valid","category_valid",
        "sub_category_valid","product_name_valid",
        "price_valid","duplicate_product_id",
        "product_name","category","sub_category"
    ])

    result = enrich_order_data(orders, customer, product)

    assert result.select("profit").first()[0] == 123.46

# COMMAND ----------

# DBTITLE 1,Test total profit aggregation
def test_total_profit_aggregation(spark):

    df = spark.createDataFrame([
        (2024, "Furniture", "Chairs", "C001", 100.0),
        (2024, "Furniture", "Chairs", "C001", 50.0)
    ], [
        "year", "category", "sub_category",
        "customer_id", "profit"
    ])

    result = aggregate_profit(df)

    assert result.select("total_profit").first()[0] == 150.0

# COMMAND ----------

# MAGIC %md
# MAGIC # Execution - PyTests

# COMMAND ----------

# DBTITLE 1,Execute
test_duplicate_customer_id(spark)
test_product_id_validation(spark)
test_price_validation(spark)
test_profit_rounding(spark)
test_total_profit_aggregation(spark)
