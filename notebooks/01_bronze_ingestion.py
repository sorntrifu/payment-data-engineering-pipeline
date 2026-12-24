# Databricks notebook source
volume_path = "/Volumes/payment_catalog/payment_data/source_files/"

files = dbutils.fs.ls(volume_path)

for file in files:
    print(file.name, file.size)

# COMMAND ----------

customers_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("mode", "PERMISSIVE")
    .csv(volume_path + "customers.csv")
)

print("Schema:")
customers_df.printSchema()

print("First records:")
display(customers_df)

# COMMAND ----------

customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.bronze.customers")

# COMMAND ----------

display(
    spark.table("payment_catalog.bronze.customers")
)

# COMMAND ----------

files = {
    "accounts": "accounts.csv",
    "cards": "cards.csv",
    "merchants": "merchants.csv",
    "authorizations": "authorizations.csv",
    "transactions": "transactions.csv"
}

for table_name, file_name in files.items():

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(volume_path + file_name)
    )

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"payment_catalog.bronze.{table_name}")

    print(f"Created Bronze table: {table_name}")

# COMMAND ----------

from pyspark.sql import functions as F

bronze_tables = [
    "customers",
    "accounts",
    "cards",
    "merchants",
    "authorizations",
    "transactions"
]

for table_name in bronze_tables:

    df = spark.table(f"payment_catalog.bronze.{table_name}")

    print(
        f"{table_name}: {df.count()} rows, "
        f"{len(df.columns)} columns"
    )