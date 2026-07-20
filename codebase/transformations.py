# Databricks notebook source
# DBTITLE 1,Create Dataframes
df_customer = spark.sql('SELECT * FROM customer')
df_products = spark.sql('SELECT * FROM products')
df_orders = spark.sql('SELECT * FROM order')

# COMMAND ----------

# MAGIC %md
# MAGIC # Task 2 - Create an enriched table for customers and products

# COMMAND ----------

# DBTITLE 1,Customers Enriched
# Enrich and validate customer records from existing DataFrame df_customer
def validate_email(email):
    import re
    return bool(re.match(r"^[\w\.-]+@[\w\.-]+\.\w+$", email)) if email else False

def validate_phone(phone):
    import re
    return bool(re.match(r"^[\d\.\-x]+$", phone)) if phone else False

def validate_postal_code(code):
    import re
    return bool(re.match(r"^\d{5}$", code)) if code else False

def validate_customer_name(name):
    import re
    return bool(re.match(r"^[A-Za-z\s\-]+$", name.strip())) if name else False

from pyspark.sql.functions import udf, trim, count
from pyspark.sql.types import BooleanType

validate_email_udf = udf(validate_email, BooleanType())
validate_phone_udf = udf(validate_phone, BooleanType())
validate_postal_code_udf = udf(validate_postal_code, BooleanType())
validate_customer_name_udf = udf(validate_customer_name, BooleanType())

from pyspark.sql import functions as F

def enrich_customer_data(df):
    """
    Enrich customer data with validation flags and duplicate indicator.
    """

    duplicate_df = (
        df.groupBy("customer_id")
          .count()
          .withColumn(
              "duplicate_customer_id",
              F.col("count") > 1
          )
          .select("customer_id", "duplicate_customer_id")
    )

    df_enriched = (
        df
        .withColumn("email_valid", validate_email_udf(F.col("email")))
        .withColumn("phone_valid", validate_phone_udf(F.col("phone")))
        .withColumn("postal_code_valid", validate_postal_code_udf(F.col("postal_code")))
        .withColumn("customer_name", F.trim(F.col("customer_name")))
        .withColumn("customer_name_valid", validate_customer_name_udf(F.col("customer_name")))
        .join(duplicate_df, on="customer_id", how="left")
    )

    return df_enriched

df_customer_enriched = enrich_customer_data(df_customer)

display(df_customer_enriched)

# COMMAND ----------

# DBTITLE 1,Products Enriched
# Enrich and validate product records from existing DataFrame df_products

def validate_product_id(pid):
    import re
    return bool(re.match(r"^[A-Z]{3}-[A-Z]{2}-\d{8}$", pid)) if pid else False

def validate_category(cat):
    return cat in ["Office Supplies", "Furniture", "Technology"] if cat else False

def validate_sub_category(sub_cat):
    return bool(sub_cat and len(sub_cat.strip()) > 0)

def validate_product_name(name):
    import re
    return bool(re.match(r'^[A-Za-z0-9\s\-"#,.]+$', name.strip())) if name else False

def validate_price(price):
    try:
        return float(price) > 0
    except:
        return False

from pyspark.sql.functions import udf, trim, count
from pyspark.sql.types import BooleanType

validate_product_id_udf = udf(validate_product_id, BooleanType())
validate_category_udf = udf(validate_category, BooleanType())
validate_sub_category_udf = udf(validate_sub_category, BooleanType())
validate_product_name_udf = udf(validate_product_name, BooleanType())
validate_price_udf = udf(validate_price, BooleanType())

from pyspark.sql import functions as F

def enrich_product_data(df):

    duplicate_df = (
        df.groupBy("product_id")
          .count()
          .withColumn(
              "duplicate_product_id",
              F.col("count") > 1
          )
          .select("product_id", "duplicate_product_id")
    )

    return (
        df
        .withColumn("product_id_valid", validate_product_id_udf(F.col("product_id")))
        .withColumn("category_valid", validate_category_udf(F.col("category")))
        .withColumn("sub_category_valid", validate_sub_category_udf(F.col("sub_category")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("product_name_valid", validate_product_name_udf(F.col("product_name")))
        .withColumn("price_valid", validate_price_udf(F.col("price_per_product")))
        .join(duplicate_df, on="product_id", how="left")
    )

df_products_enriched = enrich_product_data(df_products)

display(df_products_enriched)

# COMMAND ----------

# MAGIC %md
# MAGIC # Task 3 Create an enriched table which has
# MAGIC - Order information - Profit rounded to 2 decimal places
# MAGIC - Customer name and country
# MAGIC - Product category and sub category

# COMMAND ----------

# DBTITLE 1,Orders Enriched
# # 3. Create enriched order table
# # Join orders with customer and product info
# from pyspark.sql.functions import when, isnan, lit, round, year, to_date, expr

# df_orders_enriched = (
#     df_orders
#     .join(df_customer_enriched, on="customer_id", how="left")
#     .join(df_products_enriched, on="product_id", how="left")
#     .withColumn("profit_clean", when(
#         isnan(col("profit")) | (col("profit") == "#ERROR!"), lit(None)
#     ).otherwise(col("profit").cast("double")))
#     .withColumn("profit_rounded", round(col("profit_clean"), 2))
#     .withColumn("year", year(to_date(col("order_date"), "d/M/yyyy")))
#     .withColumn(
#         "all_validated",
#         (
#             col("email_valid") &
#             col("phone_valid") &
#             col("postal_code_valid") &
#             col("customer_name_valid") &
#             col("product_id_valid") &
#             col("category_valid") &
#             col("sub_category_valid") &
#             col("product_name_valid") &
#             col("price_valid")
#         )
#     )
#     .select(
#         col("order_id"),
#         col("order_date"),
#         col("ship_date"),
#         col("ship_mode"),
#         col("customer_id"),
#         col("customer_name"),
#         col("country"),
#         col("product_id"),
#         col("product_name"),
#         col("category"),
#         col("sub_category"),
#         col("profit_rounded").alias("profit"),
#         col("year"),
#         col("all_validated")
#     )
# )

# display(df_orders_enriched)

# COMMAND ----------

# DBTITLE 1,Func Orders Enriched
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    when,
    isnan,
    lit,
    round,
    year,
    to_date
)

def enrich_order_data(
    df_orders: DataFrame,
    df_customer_enriched: DataFrame,
    df_products_enriched: DataFrame
) -> DataFrame:
    """
    Enrich orders with customer and product information and generate
    validation and derived columns.
    """

    return (
        df_orders
        .join(df_customer_enriched, on="customer_id", how="left")
        .join(df_products_enriched, on="product_id", how="left")

        # Clean profit
        .withColumn(
            "profit_clean",
            when(
                isnan(col("profit")) | (col("profit") == "#ERROR!"),
                lit(None)
            ).otherwise(col("profit").cast("double"))
        )

        # Round profit
        .withColumn(
            "profit_rounded",
            round(col("profit_clean"), 2)
        )

        # Extract year
        .withColumn(
            "year",
            year(to_date(col("order_date"), "d/M/yyyy"))
        )

        # Overall validation flag
        .withColumn(
            "all_validated",
            (
                col("email_valid") &
                col("phone_valid") &
                col("postal_code_valid") &
                col("customer_name_valid") &
                col("product_id_valid") &
                col("category_valid") &
                col("sub_category_valid") &
                col("product_name_valid") &
                col("price_valid") &
                (~col("duplicate_customer_id")) &
                (~col("duplicate_product_id"))
            )
        )

        .select(
            "order_id",
            "order_date",
            "ship_date",
            "ship_mode",
            "customer_id",
            "customer_name",
            "country",
            "product_id",
            "product_name",
            "category",
            "sub_category",
            col("profit_rounded").alias("profit"),
            "year",
            "all_validated"
        )
    )

df_orders_enriched = enrich_order_data(
    df_orders,
    df_customer_enriched,
    df_products_enriched
)

display(df_orders_enriched)

# COMMAND ----------

# MAGIC %md
# MAGIC # Task 4 - Create an aggregate table that shows profit by 
# MAGIC - Year
# MAGIC - Product Category
# MAGIC - Product Sub Category
# MAGIC - Customer

# COMMAND ----------

# DBTITLE 1,Aggregated Profit
from pyspark.sql import DataFrame
from pyspark.sql.functions import sum as spark_sum

def aggregate_profit(df_orders_enriched: DataFrame) -> DataFrame:
    """
    Aggregate total profit by year, category, sub_category and customer_id.
    """

    return (
        df_orders_enriched
        .groupBy(
            "year",
            "category",
            "sub_category",
            "customer_id"
        )
        .agg(
            spark_sum("profit").alias("total_profit")
        )
        .orderBy(
            "year",
            "category",
            "sub_category",
            "customer_id"
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC # Task 5 - Using SQL output the following aggregates
# MAGIC - Profit by Year
# MAGIC - Profit by Year + Product Category
# MAGIC - Profit by Customer
# MAGIC - Profit by Customer + Year

# COMMAND ----------

# DBTITLE 1,SQL O/P
# Register enriched orders DataFrame as a temp view for SQL queries
df_orders_enriched.createOrReplaceTempView("v_orders_enriched")

# Profit by Year
profit_by_year = spark.sql("""
    SELECT year, SUM(profit) AS total_profit
    FROM v_orders_enriched
    GROUP BY year
    ORDER BY year
""")
display(profit_by_year)

# Profit by Year + Product Category
profit_by_year_category = spark.sql("""
    SELECT year, category, SUM(profit) AS total_profit
    FROM v_orders_enriched
    GROUP BY year, category
    ORDER BY year, category
""")
display(profit_by_year_category)

# Profit by Customer
profit_by_customer = spark.sql("""
    SELECT customer_id, customer_name, SUM(profit) AS total_profit
    FROM v_orders_enriched
    GROUP BY customer_id, customer_name
    ORDER BY customer_id
""")
display(profit_by_customer)

# Profit by Customer + Year
profit_by_customer_year = spark.sql("""
    SELECT customer_id, customer_name, year, SUM(profit) AS total_profit
    FROM v_orders_enriched
    GROUP BY customer_id, customer_name, year
    ORDER BY customer_id, year
""")
display(profit_by_customer_year)