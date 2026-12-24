# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Database schemas
SILVER_SCHEMA = "payment_catalog.silver"
GOLD_SCHEMA = "payment_catalog.gold"

print("Gold notebook initialized successfully!")

# COMMAND ----------

# Load validated Silver tables

transactions = spark.table(f"{SILVER_SCHEMA}.transactions")
authorizations = spark.table(f"{SILVER_SCHEMA}.authorizations")
cards = spark.table(f"{SILVER_SCHEMA}.cards")
accounts = spark.table(f"{SILVER_SCHEMA}.accounts")
customers = spark.table(f"{SILVER_SCHEMA}.customers")
merchants = spark.table(f"{SILVER_SCHEMA}.merchants")

print("Silver tables loaded successfully!")

# COMMAND ----------

for name, df in {
    "transactions": transactions,
    "authorizations": authorizations,
    "cards": cards,
    "accounts": accounts,
    "customers": customers,
    "merchants": merchants
}.items():
    print(f"{name}: {df.count()} rows")

# COMMAND ----------

transaction_summary = (
    transactions.alias("t")

    # Transaction -> Authorization
    .join(
        authorizations.alias("a"),
        F.col("t.authorization_id") == F.col("a.authorization_id"),
        "left"
    )

    # Transaction -> Card
    .join(
        cards.alias("c"),
        F.col("t.card_id") == F.col("c.card_id"),
        "left"
    )

    # Card -> Account
    .join(
        accounts.alias("acc"),
        F.col("c.account_id") == F.col("acc.account_id"),
        "left"
    )

    # Account -> Customer
    .join(
        customers.alias("cu"),
        F.col("acc.customer_id") == F.col("cu.customer_id"),
        "left"
    )

    # Transaction -> Merchant
    .join(
        merchants.alias("m"),
        F.col("t.merchant_id") == F.col("m.merchant_id"),
        "left"
    )

    .select(
        # Transaction
        F.col("t.transaction_id"),
        F.col("t.order_reference"),
        F.col("t.transaction_status"),
        F.col("t.transaction_amount_parsed").alias("transaction_amount"),
        F.col("t.currency"),
        F.col("t.transaction_at_parsed").alias("transaction_at"),
        F.col("t.settled_at_parsed").alias("settled_at"),

        # Customer
        F.col("cu.customer_id"),
        F.col("cu.first_name"),
        F.col("cu.last_name"),
        F.col("cu.customer_type"),
        F.col("cu.country").alias("customer_country"),

        # Account
        F.col("acc.account_id"),
        F.col("acc.account_type"),
        F.col("acc.account_status"),

        # Card
        F.col("c.card_id"),
        F.col("c.card_type"),
        F.col("c.card_brand"),
        F.col("c.card_last_four"),

        # Authorization
        F.col("a.authorization_id"),
        F.col("a.authorization_status"),
        F.col("a.response_code"),
        F.col("a.channel"),

        # Merchant
        F.col("m.merchant_id"),
        F.col("m.merchant_name"),
        F.col("m.merchant_category"),
        F.col("m.country").alias("merchant_country"),
        F.col("m.settlement_currency")
    )
)

print("Transaction summary created!")

# COMMAND ----------

print("Rows:", transaction_summary.count())
print("Columns:", len(transaction_summary.columns))

display(transaction_summary.orderBy("transaction_id"))

# COMMAND ----------

transaction_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{GOLD_SCHEMA}.transaction_summary")

print("transaction_summary saved successfully!")

# COMMAND ----------

spark.table(
    f"{GOLD_SCHEMA}.transaction_summary"
).printSchema()

print(
    "Saved rows:",
    spark.table(f"{GOLD_SCHEMA}.transaction_summary").count()
)

# COMMAND ----------

customer_transaction_metrics = (
    transaction_summary
    .groupBy(
        "customer_id",
        "first_name",
        "last_name",
        "customer_type",
        "customer_country",
        "currency"
    )
    .agg(
        F.count("transaction_id").alias("total_transactions"),

        F.sum(
            F.when(
                F.col("transaction_status") == "CAPTURED", 1
            ).otherwise(0)
        ).alias("captured_transactions"),

        F.sum(
            F.when(
                F.col("transaction_status") == "DECLINED", 1
            ).otherwise(0)
        ).alias("declined_transactions"),

        F.sum(
            F.when(
                F.col("transaction_status") == "CAPTURED",
                F.col("transaction_amount")
            ).otherwise(F.lit(0))
        ).alias("captured_amount"),

        F.sum(
            F.when(
                F.col("transaction_status") == "DECLINED",
                F.col("transaction_amount")
            ).otherwise(F.lit(0))
        ).alias("declined_amount")
    )
)

print("Customer transaction metrics created!")

# COMMAND ----------

print("Rows:", customer_transaction_metrics.count())

display(
    customer_transaction_metrics.orderBy("customer_id", "currency")
)

# COMMAND ----------

customer_transaction_metrics.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{GOLD_SCHEMA}.customer_transaction_metrics")

print("customer_transaction_metrics saved successfully!")

# COMMAND ----------

saved_metrics = spark.table(
    f"{GOLD_SCHEMA}.customer_transaction_metrics"
)

print("Saved rows:", saved_metrics.count())
display(saved_metrics.orderBy("customer_id", "currency"))

# COMMAND ----------

merchant_performance = (
    transaction_summary
    .groupBy(
        "merchant_id",
        "merchant_name",
        "merchant_category",
        "merchant_country",
        "settlement_currency",
        "currency"
    )
    .agg(
        F.count("transaction_id").alias("total_transactions"),

        F.sum(
            F.when(F.col("transaction_status") == "CAPTURED", 1)
            .otherwise(0)
        ).alias("captured_transactions"),

        F.sum(
            F.when(F.col("transaction_status") == "DECLINED", 1)
            .otherwise(0)
        ).alias("declined_transactions"),

        F.sum(
            F.when(
                F.col("transaction_status") == "CAPTURED",
                F.col("transaction_amount")
            ).otherwise(F.lit(0))
        ).alias("captured_amount"),

        F.sum(
            F.when(
                F.col("transaction_status") == "DECLINED",
                F.col("transaction_amount")
            ).otherwise(F.lit(0))
        ).alias("declined_amount")
    )
    .withColumn(
        "decline_rate_pct",
        F.round(
            F.col("declined_transactions") /
            F.col("total_transactions") * 100,
            2
        )
    )
)

print("Merchant performance created!")

# COMMAND ----------

print("Rows:", merchant_performance.count())

display(
    merchant_performance.orderBy("merchant_id", "currency")
)

# COMMAND ----------

merchant_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{GOLD_SCHEMA}.merchant_performance")

print("merchant_performance saved successfully!")

# COMMAND ----------

saved_merchant_performance = spark.table(
    f"{GOLD_SCHEMA}.merchant_performance"
)

print("Saved rows:", saved_merchant_performance.count())

display(
    saved_merchant_performance.orderBy("merchant_id", "currency")
)

# COMMAND ----------

gold_tables = [
    "transaction_summary",
    "customer_transaction_metrics",
    "merchant_performance"
]

for table_name in gold_tables:
    df = spark.table(f"{GOLD_SCHEMA}.{table_name}")

    print(
        f"{table_name}: "
        f"{df.count()} rows, "
        f"{len(df.columns)} columns"
    )